package main

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"math/rand"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/PuerkitoBio/goquery"
	"github.com/chromedp/chromedp"

	// The blank import is for the side-effect of registering the driver.
	_ "github.com/mattn/go-sqlite3"
	"github.com/temoto/robotstxt"
	"gopkg.in/yaml.v3"
)

const (
	// 重試次數
	maxRetries = 3
	// 重試間隔
	retryInterval = 2 * time.Second
	// 用於 robots.txt 檢查的爬蟲 User-Agent
	CrawlerUserAgent = "Go-Web-Scraper-Example/1.0"
)

// ErrNotModified is a sentinel error returned when a page has not been modified.
var ErrNotModified = errors.New("not modified")

// ErrDisallowedByRobots is a sentinel error for URLs blocked by robots.txt.
var ErrDisallowedByRobots = errors.New("disallowed by robots.txt")

// userAgents will be loaded from a file at runtime.
var userAgents []string

// proxies will be loaded from a file at runtime.
var proxies []string

// Job 用於定義一個抓取任務，包含 URL 和其所在的深度
type Job struct {
	ID      int64
	URL     string
	Depth   int
	Retries int
}

// Result 用於存放單個網頁的爬取結果
type Result struct {
	URL   string
	Data  map[string]string
	Links []string // 提取到的內部連結
	Err   error
}

// robotsCache is a thread-safe cache for robots.txt data.
type robotsCache struct {
	mu sync.Mutex
	m  map[string]*robotstxt.RobotsData
}

// WorkerState manages the crawler's worker pool size.
type WorkerState struct {
	mu     sync.Mutex
	target int
	active int
}

// ExtractionRule 定義了如何提取一條資料
type ExtractionRule struct {
	Selector string `yaml:"selector"`
	Attr     string `yaml:"attr"` // 可選：如果為空，則獲取文字內容。否則，獲取屬性值。
}

// Config holds all configuration for the application.
type Config struct {
	MaxDepth         int                       `yaml:"maxDepth"`
	Workers          int                       `yaml:"workers"`
	UrlsFile         string                    `yaml:"urlsFile"`
	IfModifiedSince  string                    `yaml:"ifModifiedSince"`
	UserAgentsFile   string                    `yaml:"userAgentsFile"`
	ProxyFile        string                    `yaml:"proxyFile"`
	MinDelay         time.Duration             `yaml:"minDelay"`
	MaxDelay         time.Duration             `yaml:"maxDelay"`
	FailedURLsFile   string                    `yaml:"failedURLsFile"`
	RequeueFailed    bool                      `yaml:"requeueFailed"`
	MaxRequeues      int                       `yaml:"maxRequeues"`
	LogLevel         string                    `yaml:"logLevel"`
	DatabasePath     string                    `yaml:"databasePath"`
	ExtractionRules  map[string]ExtractionRule `yaml:"extractionRules"`
	JSRenderPatterns []string                  `yaml:"jsRenderPatterns"`
	JSRenderTimeout  time.Duration             `yaml:"jsRenderTimeout"`
}

// CrawlerState manages the running/paused state of the crawler.
type CrawlerState struct {
	mu     sync.Mutex
	cond   *sync.Cond
	paused bool
}

// NewCrawlerState creates a new CrawlerState.
func NewCrawlerState() *CrawlerState {
	s := &CrawlerState{}
	s.cond = sync.NewCond(&s.mu)
	return s
}

// Pause sets the state to paused.
func (s *CrawlerState) Pause() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.paused = true
	slog.Info("爬蟲已暫停")
}

// Resume sets the state to running and wakes up all waiting workers.
func (s *CrawlerState) Resume() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.paused = false
	slog.Info("爬蟲已恢復")
	s.cond.Broadcast() // Wake up all workers
}

// WaitIfPaused blocks the calling goroutine if the state is paused.
func (s *CrawlerState) WaitIfPaused() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for s.paused {
		slog.Debug("工人已暫停，等待恢復信號...")
		s.cond.Wait() // Atomically unlocks mu and waits. Re-locks mu on wake up.
	}
}

// IsPaused returns the current paused state.
func (s *CrawlerState) IsPaused() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.paused
}

// parseHTMLContent 接收 HTML 內容並根據規則提取資料和連結。
func parseHTMLContent(htmlReader io.Reader, base *url.URL, rules map[string]ExtractionRule) (map[string]string, []string, error) {
	doc, err := goquery.NewDocumentFromReader(htmlReader)
	if err != nil {
		return nil, nil, fmt.Errorf("無法解析 HTML: %w", err)
	}

	// 根據規則提取資料
	extractedData := make(map[string]string)
	for key, rule := range rules {
		selection := doc.Find(rule.Selector)
		if rule.Attr != "" {
			// 提取屬性
			if val, exists := selection.Attr(rule.Attr); exists {
				extractedData[key] = val
			}
		} else {
			// 提取文字
			extractedData[key] = strings.TrimSpace(selection.First().Text())
		}
	}

	// 提取所有連結 (<a> 標籤的 href 屬性)
	var links []string
	doc.Find("a").Each(func(i int, s *goquery.Selection) {
		if href, exists := s.Attr("href"); exists {
			href = strings.TrimSpace(href)
			if href == "" {
				return
			}
			resolvedURL, err := base.Parse(href)
			if err != nil {
				return
			}

			// 檢查 URL 的協定 (Scheme)，只處理 http 和 https
			if resolvedURL.Scheme != "http" && resolvedURL.Scheme != "https" {
				return
			}

			if resolvedURL.Hostname() == base.Hostname() {
				links = append(links, resolvedURL.String())
			}
		}
	})

	return extractedData, links, nil
}

// scrapePage 負責爬取單一網頁，可選擇使用 JS 渲染，然後解析內容。
func scrapePage(browserCtx context.Context, client *http.Client, urlStr string, ifModifiedSince time.Time, rules map[string]ExtractionRule, useJSRender bool, jsTimeout time.Duration) (Result, error) {
	if useJSRender {
		slog.Debug("使用 JS 渲染抓取頁面", "url", urlStr)
		var htmlContent, finalURLStr string

		// 為 chromedp 任務設定一個總體超時
		taskCtx, cancel := context.WithTimeout(browserCtx, jsTimeout+15*time.Second) // 增加緩衝時間
		defer cancel()

		err := chromedp.Run(taskCtx,
			chromedp.Navigate(urlStr),
			chromedp.Sleep(jsTimeout), // 等待 JS 執行
			chromedp.OuterHTML("html", &htmlContent),
			chromedp.Location(&finalURLStr),
		)

		if err != nil {
			return Result{URL: urlStr}, fmt.Errorf("chromedp 執行失敗: %w", err)
		}

		finalURL, err := url.Parse(finalURLStr)
		if err != nil {
			return Result{URL: urlStr}, fmt.Errorf("無法解析 chromedp 返回的最終 URL: %w", err)
		}

		data, links, err := parseHTMLContent(strings.NewReader(htmlContent), finalURL, rules)
		if err != nil {
			return Result{URL: urlStr}, err
		}
		return Result{URL: urlStr, Data: data, Links: links}, nil
	}

	// --- 以下為標準 HTTP 抓取邏輯 ---
	var lastErr error
	for attempt := 1; attempt <= maxRetries; attempt++ {
		req, err := http.NewRequest("GET", urlStr, nil)
		if err != nil {
			return Result{URL: urlStr}, fmt.Errorf("無法建立請求: %v", err)
		}
		if !ifModifiedSince.IsZero() {
			req.Header.Set("If-Modified-Since", ifModifiedSince.Format(time.RFC1123))
		}
		req.Header.Set("User-Agent", userAgents[rand.Intn(len(userAgents))])

		res, err := client.Do(req)
		if err != nil {
			lastErr = fmt.Errorf("無法請求 URL: %v", err)
			slog.Info("請求失敗，正在重試...", "url", urlStr, "attempt", attempt, "max_retries", maxRetries, "error", lastErr)
			time.Sleep(retryInterval)
			continue
		}
		defer res.Body.Close()

		switch res.StatusCode {
		case http.StatusOK:
			data, links, err := parseHTMLContent(res.Body, res.Request.URL, rules)
			if err != nil {
				return Result{URL: urlStr}, err
			}
			return Result{URL: urlStr, Data: data, Links: links}, nil
		case http.StatusNotModified:
			return Result{URL: urlStr}, ErrNotModified
		case http.StatusInternalServerError, http.StatusServiceUnavailable, http.StatusBadGateway:
			lastErr = fmt.Errorf("伺服器錯誤: %d %s", res.StatusCode, res.Status)
			slog.Info("伺服器錯誤，正在重試...", "url", urlStr, "attempt", attempt, "max_retries", maxRetries, "error", lastErr)
			time.Sleep(retryInterval)
			continue
		default:
			return Result{URL: urlStr}, fmt.Errorf("狀態碼錯誤: %d %s", res.StatusCode, res.Status)
		}
	}

	return Result{URL: urlStr}, fmt.Errorf("所有 %d 次重試均失敗: %v", maxRetries, lastErr)
}

// isAllowedByRobots 檢查 URL 是否允許根據主機的 robots.txt 進行爬取。
// 它使用快取來避免為同一主機重複獲取 robots.txt。
func isAllowedByRobots(client *http.Client, cache *robotsCache, targetURL string) (bool, error) {
	u, err := url.Parse(targetURL)
	if err != nil {
		return false, fmt.Errorf("無法解析 URL: %w", err)
	}

	host := u.Host
	cache.mu.Lock()
	robots, found := cache.m[host]
	cache.mu.Unlock()

	if !found {
		robotsURL := u.Scheme + "://" + u.Host + "/robots.txt"
		slog.Debug("正在獲取 robots.txt", "url", robotsURL)

		resp, err := client.Get(robotsURL)
		if err != nil {
			// 網路錯誤，通常假設允許訪問是安全的做法
			slog.Warn("無法獲取 robots.txt，假設允許訪問", "host", host, "error", err)
			// 快取 nil 以防止對此主機的每個請求都重新獲取
			cache.mu.Lock()
			cache.m[host] = nil // 標記為已嘗試
			cache.mu.Unlock()
			return true, nil
		}
		defer resp.Body.Close()

		robots, err = robotstxt.FromResponse(resp)
		if err != nil {
			slog.Warn("無法解析 robots.txt，假設允許訪問", "host", host, "error", err)
			cache.mu.Lock()
			cache.m[host] = nil // 標記為已嘗試
			cache.mu.Unlock()
			return true, nil
		}

		cache.mu.Lock()
		cache.m[host] = robots
		cache.mu.Unlock()
	}

	if robots == nil {
		// 這意味著我們之前嘗試獲取/解析失敗，所以我們假設允許
		return true, nil
	}

	return robots.TestAgent(u.Path, CrawlerUserAgent), nil
}

func main() {
	var configPath string
	flag.StringVar(&configPath, "config", "config.yaml", "設定檔路徑")
	flag.Parse()

	config, err := loadConfig(configPath)
	if err != nil {
		slog.Error("無法載入設定", "error", err)
		os.Exit(1)
	}

	var cutoffTime time.Time
	if config.IfModifiedSince != "" {
		duration, err := time.ParseDuration(config.IfModifiedSince)
		if err != nil {
			slog.Error("無法解析 ifModifiedSince 參數", "value", config.IfModifiedSince, "error", err)
			os.Exit(1)
		}
		cutoffTime = time.Now().Add(-duration)
		slog.Info("將只抓取在此時間之後修改過的頁面", "since", cutoffTime.Format(time.RFC3339))
	}

	minDelay := config.MinDelay
	maxDelay := config.MaxDelay
	if minDelay > 0 || maxDelay > 0 {
		if minDelay > maxDelay {
			slog.Error("-min-delay 不能大於 -max-delay")
			os.Exit(1)
		}
		slog.Info("已啟用隨機延遲", "min", minDelay, "max", maxDelay)
	}

	// 從檔案載入 User-Agent
	loadedUserAgents, err := readLinesFromFile(config.UserAgentsFile)
	// 僅在錯誤不是「檔案不存在」時記錄警告
	if err != nil && !os.IsNotExist(err) {
		slog.Warn("無法讀取 User-Agent 檔案，將使用預設值", "file", config.UserAgentsFile, "error", err)
	}
	if len(loadedUserAgents) > 0 {
		userAgents = loadedUserAgents
		slog.Info("從檔案中載入 User-Agent", "count", len(userAgents))
	}
	// 如果列表為空，則使用後備 User-Agent 以避免 panic
	if len(userAgents) == 0 {
		userAgents = []string{CrawlerUserAgent}
		slog.Warn("User-Agent 列表為空或檔案不存在，使用預設 User-Agent", "user_agent", CrawlerUserAgent)
	}

	// 從檔案載入代理伺服器列表
	loadedProxies, err := readLinesFromFile(config.ProxyFile)
	if err != nil && !os.IsNotExist(err) {
		slog.Warn("無法讀取代理伺服器檔案", "file", config.ProxyFile, "error", err)
	}
	if len(loadedProxies) > 0 {
		proxies = loadedProxies
		slog.Info("從檔案中載入代理伺服器", "count", len(proxies))
	}

	// 設定日誌輸出：同時輸出到終端機和檔案
	logFile, err := os.OpenFile("crawler.log", os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0666)
	if err != nil {
		slog.Error("無法開啟日誌檔案", "error", err)
		os.Exit(1)
	}
	defer logFile.Close()

	// 建立一個將日誌同時寫入檔案和終端機的 MultiWriter
	mw := io.MultiWriter(os.Stdout, logFile)

	// 設定 slog
	var level slog.Level
	switch strings.ToLower(config.LogLevel) {
	case "debug":
		level = slog.LevelDebug
	case "info":
		level = slog.LevelInfo
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}
	logger := slog.New(slog.NewJSONHandler(mw, &slog.HandlerOptions{Level: level}))
	slog.SetDefault(logger)

	// 1. 設定 Context 以實現優雅關閉
	// 當接收到作業系統中斷信號 (如 Ctrl+C) 時，cancel 函式會被呼叫
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		sig := <-sigChan
		slog.Info("收到信號，準備優雅關閉", "signal", sig)
		slog.Info("將不再接受新任務，並等待現有任務完成")
		cancel()
	}()

	// 從 urls.txt 檔案讀取要爬取的目標網站列表
	urlsToScrape, err := readLinesFromFile(config.UrlsFile)
	if err != nil {
		slog.Error("無法讀取 URL 檔案", "file", config.UrlsFile, "error", err)
		os.Exit(1)
	}

	if len(urlsToScrape) == 0 {
		slog.Info("URL 檔案為空，沒有任務需要執行")
		return
	}

	// 初始化資料庫
	db, err := initDB(config.DatabasePath)
	if err != nil {
		slog.Error("無法初始化資料庫", "error", err)
		os.Exit(1)
	}
	defer db.Close()

	// --- 設定 Chromedp ---
	// 建立一個帶有取消功能的 allocator context
	allocOpts := append(chromedp.DefaultExecAllocatorOptions[:],
		chromedp.Flag("headless", true),
		chromedp.Flag("disable-gpu", true),
	)
	allocCtx, cancelAlloc := chromedp.NewExecAllocator(ctx, allocOpts...)
	defer cancelAlloc()

	// 建立瀏覽器主 context
	browserCtx, cancelBrowser := chromedp.NewContext(allocCtx, chromedp.WithLogf(log.Printf))
	defer cancelBrowser()
	slog.Info("無頭瀏覽器 context 已建立")

	// 從資料庫獲取初始的待處理任務數量，以正確初始化儀表板
	var initialQueuedJobs int
	err = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM jobs WHERE status = 'queued' OR status = 'processing'").Scan(&initialQueuedJobs)
	if err != nil {
		slog.Error("無法從資料庫獲取初始佇列任務數量", "error", err)
		os.Exit(1)
	}
	slog.Info("從資料庫發現待處理任務", "count", initialQueuedJobs)

	// 從資料庫載入儀表板的歷史統計數據
	initialStats, err := loadDashboardStats(db)
	if err != nil {
		slog.Warn("無法載入儀表板歷史統計", "error", err)
	}

	// 設定儀表板的初始佇列計數
	initialStats.JobsQueued = initialQueuedJobs

	// 建立工人狀態管理器
	var workerState = &WorkerState{target: config.Workers}
	var workerIDCounter int32
	var wg sync.WaitGroup
	jobChan := make(chan Job, config.Workers*2)

	// 建立爬蟲狀態管理器
	crawlerState := NewCrawlerState()

	// 2. 建立並運行儀表板
	getWorkerStateFunc := func() (int, int) {
		workerState.mu.Lock()
		defer workerState.mu.Unlock()
		return workerState.active, workerState.target
	}
	dashboard := NewDashboard(initialStats, crawlerState, getWorkerStateFunc)
	go dashboard.Run()

	http.HandleFunc("/", dashboard.ServeHome)
	http.HandleFunc("/ws", dashboard.ServeWS)

	// 3. 增加健康檢查 (health check) 的 API 端點
	http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")

		// 檢查資料庫連線
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := db.PingContext(ctx); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			json.NewEncoder(w).Encode(map[string]string{
				"status":  "error",
				"details": "database connection is not available",
			})
			slog.Error("健康檢查失敗：無法連線到資料庫", "error", err)
			return
		}

		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
	})

	// 4. 增加暫停和恢復的 API 端點
	http.HandleFunc("/pause", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		crawlerState.Pause()
		// 手動觸發一次儀表板廣播，以立即更新 UI 狀態
		dashboard.broadcast()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
	})

	http.HandleFunc("/resume", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		crawlerState.Resume()
		// 手動觸發一次儀表板廣播，以立即更新 UI 狀態
		dashboard.broadcast()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
	})

	// visited 用於儲存已訪問或已在任務佇列中的 URL，以避免重複抓取
	// 使用一個帶有互斥鎖的結構來保證並發安全
	visited := struct {
		mu sync.Mutex
		m  map[string]bool
	}{m: make(map[string]bool)}

	// 用於 robots.txt 數據的快取
	robotsCache := &robotsCache{m: make(map[string]*robotstxt.RobotsData)}

	results := make(chan Result, len(urlsToScrape))
	transport := &http.Transport{
		Proxy: func(req *http.Request) (*url.URL, error) {
			if len(proxies) == 0 {
				return nil, nil // 如果沒有設定代理，則不使用
			}
			// 從列表中隨機選擇一個代理
			proxyStr := proxies[rand.Intn(len(proxies))]
			proxyURL, err := url.Parse(proxyStr)
			if err != nil {
				slog.Warn("無法解析代理 URL，將不使用代理", "proxy_url", proxyStr, "error", err)
				return nil, nil // 解析失敗時不使用代理
			}
			slog.Debug("使用代理", "target_host", req.URL.Host, "proxy_host", proxyURL.Host)
			return proxyURL, nil
		},
		// DialContext 用於設定更精細的連線超時
		DialContext: (&net.Dialer{
			Timeout:   10 * time.Second, // 連線超時：建立 TCP 連線的最長時間
			KeepAlive: 30 * time.Second, // TCP Keep-Alive
		}).DialContext,
		TLSHandshakeTimeout:   10 * time.Second, // TLS 握手超時
		ResponseHeaderTimeout: 10 * time.Second, // 等待伺服器回應標頭的超時
		IdleConnTimeout:       90 * time.Second, // 連線池中空閒連線的存活時間
	}
	client := &http.Client{
		// 移除這個整體的超時，因為 Transport 中已經有了更精細的控制
		Transport: transport,
	}

	// spawnWorker 是一個閉包，用於啟動一個新的工人 goroutine
	spawnWorker := func(browserCtx context.Context, jobChan <-chan Job) {
		id := atomic.AddInt32(&workerIDCounter, 1)

		workerState.mu.Lock()
		workerState.active++
		workerState.mu.Unlock()
		wg.Add(1)

		go func(workerID int) {
			slog.Debug("工人已啟動", "worker", workerID)
			defer func() {
				workerState.mu.Lock()
				workerState.active--
				slog.Info("工人已停止", "worker", workerID, "active_workers", workerState.active)
				workerState.mu.Unlock()
				wg.Done()
			}()

			for {
				crawlerState.WaitIfPaused()

				var job Job
				var ok bool
				select {
				case job, ok = <-jobChan:
					if !ok {
						return // Channel closed, worker should exit.
					}
				case <-ctx.Done():
					return // Context cancelled, worker should exit.
				}

				allowed, err := isAllowedByRobots(client, robotsCache, job.URL)
				if err != nil {
					slog.Warn("無法檢查 robots.txt", "url", job.URL, "error", err)
				}
				if !allowed {
					slog.Info("因 robots.txt 規則跳過 URL", "url", job.URL)
					dashboard.CompleteJob(Result{URL: job.URL, Err: ErrDisallowedByRobots})
					db.ExecContext(ctx, "UPDATE jobs SET status = 'done' WHERE id = ?", job.ID)
					continue
				}

				// 檢查是否需要使用 JS 渲染
				useJSRender := false
				for _, pattern := range config.JSRenderPatterns {
					if match, _ := filepath.Match(pattern, job.URL); match {
						useJSRender = true
						break
					}
				}

				var taskCtx context.Context
				var taskCancel context.CancelFunc = func() {} // no-op cancel
				if useJSRender {
					taskCtx, taskCancel = chromedp.NewContext(browserCtx)
				} else {
					taskCtx = context.Background() // 對於 HTTP 請求，背景 context 即可
				}

				result, err := scrapePage(taskCtx, client, job.URL, cutoffTime, config.ExtractionRules, useJSRender, config.JSRenderTimeout)
				taskCancel() // 確保取消 context (對於 HTTP 路徑是 no-op)

				isRequeueableFailure := err != nil && !errors.Is(err, ErrNotModified) && !errors.Is(err, ErrDisallowedByRobots)

				if isRequeueableFailure && config.RequeueFailed && job.Retries < config.MaxRequeues {
					slog.Info("任務失敗，將重新加入佇列", "url", job.URL, "attempt", job.Retries+1, "max_attempts", config.MaxRequeues+1, "error", err)
					// 將任務狀態重設為 'queued' 並增加重試次數
					_, err := db.ExecContext(ctx, "UPDATE jobs SET status = 'queued', retries = ? WHERE id = ?", job.Retries+1, job.ID)
					if err != nil {
						slog.Error("重新入隊任務失敗", "job_id", job.ID, "error", err)
					}
				} else {
					if errors.Is(err, ErrNotModified) {
						slog.Info("頁面未修改，跳過", "url", job.URL)
					}
					result.Err = err
					dashboard.CompleteJob(result)
					results <- result
					db.ExecContext(ctx, "UPDATE jobs SET status = ? WHERE id = ?", IIf(err == nil, "done", "failed"), job.ID)

					if err == nil && job.Depth < config.MaxDepth && ctx.Err() == nil {
						var newLinks []string
						visited.mu.Lock()
						for _, link := range result.Links {
							if !visited.m[link] {
								visited.m[link] = true
								newLinks = append(newLinks, link)
							}
						}
						visited.mu.Unlock()

						for _, link := range newLinks {
							res, err := db.ExecContext(ctx, "INSERT OR IGNORE INTO jobs (url, depth, retries, status) VALUES (?, ?, ?, 'queued')", link, job.Depth+1, 0)
							if err != nil {
								slog.Error("插入新任務失敗", "url", link, "error", err)
								continue
							}
							rowsAffected, _ := res.RowsAffected()
							if rowsAffected > 0 {
								dashboard.AddJob()
							}
						}
					}
				}

				if maxDelay > 0 {
					delayRange := maxDelay - minDelay
					randomDelay := minDelay
					if delayRange > 0 {
						randomDelay += time.Duration(rand.Int63n(int64(delayRange)))
					}
					slog.Debug("執行抓取後延遲", "worker", workerID, "delay", randomDelay)
					time.Sleep(randomDelay)
				}

				// 檢查是否需要縮減工人數量
				workerState.mu.Lock()
				if workerState.active > workerState.target {
					workerState.mu.Unlock()
					slog.Info("縮減工人數量，工人正在關閉", "worker", workerID)
					return // 優雅地退出此 goroutine
				}
				workerState.mu.Unlock()
			}
		}(int(id))
	}

	// 5. 增加動態調整工人數量的 API 端點
	http.HandleFunc("/set-workers", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		countStr := r.URL.Query().Get("count")
		newCount, err := strconv.Atoi(countStr)
		if err != nil || newCount < 0 {
			http.Error(w, "Invalid count parameter", http.StatusBadRequest)
			return
		}

		workerState.mu.Lock()
		oldTarget := workerState.target
		workerState.target = newCount
		currentActive := workerState.active
		slog.Info("正在調整工人數量", "from", oldTarget, "to", newCount, "active", currentActive)
		workerState.mu.Unlock()

		// 如果需要增加工人，則啟動新的工人
		if newCount > currentActive {
			toStart := newCount - currentActive
			slog.Info("需要啟動新的工人", "count", toStart)
			for i := 0; i < toStart; i++ {
				spawnWorker(browserCtx, jobChan)
			}
		}

		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
	})

	go func() {
		slog.Info("儀表板已啟動", "url", "http://localhost:8080")
		if err := http.ListenAndServe(":8080", nil); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Warn("儀表板伺服器關閉", "error", err)
		}
	}()

	// 啟動任務分派器
	go startTaskDispatcher(ctx, db, jobChan)

	slog.Info("從檔案中讀取 URL", "count", len(urlsToScrape))

	// 6. 在 goroutine 中分派初始任務
	go func() {
		visited.mu.Lock()
		for _, u := range urlsToScrape {
			// 檢查 context 是否已在啟動時就被取消
			if ctx.Err() != nil {
				break
			}
			if !visited.m[u] {
				res, err := db.ExecContext(ctx, "INSERT OR IGNORE INTO jobs (url, depth, retries, status) VALUES (?, ?, ?, 'queued')", u, 0, 0)
				if err != nil {
					slog.Error("插入初始任務失敗", "url", u, "error", err)
					continue
				}
				rowsAffected, _ := res.RowsAffected()
				if rowsAffected > 0 {
					dashboard.AddJob()
				}
				visited.m[u] = true
			}
		}
		visited.mu.Unlock()

		// 在分派完初始任務後，啟動工人池
		slog.Info("爬蟲啟動", "workers", config.Workers, "depth", config.MaxDepth)
		for i := 0; i < config.Workers; i++ {
			spawnWorker(browserCtx, jobChan)
		}
	}()

	// 7. 啟動一個 Goroutine 來等待所有工人結束，然後安全地關閉 results channel
	go func() {
		wg.Wait()
		close(results)
	}()

	// 8. 啟動一個 Goroutine 來監控任務完成情況，並在適當時機關閉 jobChan
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return // 主 context 被取消，停止監控
			case <-ticker.C:
				var pendingCount int
				err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM jobs WHERE status = 'queued' OR status = 'processing'").Scan(&pendingCount)
				if err == nil && pendingCount == 0 {
					slog.Info("所有任務已完成，準備關閉。")
					time.Sleep(5 * time.Second) // 最後等待，以防有飛行中的任務或資料庫延遲
					// 再次檢查，確保在等待期間沒有新任務加入
					err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM jobs WHERE status = 'queued' OR status = 'processing'").Scan(&pendingCount)
					if err == nil && pendingCount == 0 {
						slog.Info("確認所有任務完成，關閉任務通道。")
						close(jobChan) // 關閉 jobChan，通知分派器和工人停止
						return
					}
				}
			}
		}
	}()

	slog.Info("等待爬取結果...")

	slog.Info("結果將會儲存到 crawler.db 資料庫中")

	// 如果指定，則開啟用於寫入失敗 URL 的檔案
	var failedURLsFileHandle *os.File
	if config.FailedURLsFile != "" {
		var err error
		failedURLsFileHandle, err = os.OpenFile(config.FailedURLsFile, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0666)
		if err != nil {
			slog.Error("無法開啟失敗 URL 檔案", "file", config.FailedURLsFile, "error", err)
			os.Exit(1)
		}
		defer failedURLsFileHandle.Close()
		slog.Info("失敗的 URL 將被寫入", "file", config.FailedURLsFile)
	}

	// 9. 優化資料庫寫入：預先準備 SQL 語句
	stmt, err := db.Prepare("INSERT OR REPLACE INTO results (url, data, links, error) VALUES (?, ?, ?, ?)")
	if err != nil {
		slog.Error("無法準備資料庫語句", "error", err)
		os.Exit(1)
	}
	defer stmt.Close()

	// 10. 從 Channel 讀取、印出並寫入資料庫
	// 這個 for 迴圈會一直等待，直到 channel 被關閉才會結束
	for result := range results {
		// 仍然在終端機印出結果，方便即時查看
		if result.Err != nil {
			fmt.Printf("網址: %s\n", result.URL)
			fmt.Printf("  └─ 錯誤: %v\n", result.Err)
			// 如果設定了，則將真正的失敗 URL 寫入檔案
			if failedURLsFileHandle != nil {
				// 不要記錄預期的「失敗」，例如跳過的頁面
				if !errors.Is(result.Err, ErrNotModified) && !errors.Is(result.Err, ErrDisallowedByRobots) {
					if _, err := fmt.Fprintln(failedURLsFileHandle, result.URL); err != nil {
						slog.Warn("無法寫入失敗的 URL 到檔案", "url", result.URL, "error", err)
					}
				}
			}
		} else {
			fmt.Printf("網址: %s\n", result.URL)
			for key, value := range result.Data {
				fmt.Printf("  └─ %s: %s\n", key, value)
			}
			fmt.Printf("  └─ 找到 %d 個內部連結\n", len(result.Links))
		}

		// 將結果寫入資料庫
		if err := saveResultToDB(stmt, result); err != nil {
			slog.Warn("無法儲存結果到資料庫", "url", result.URL, "error", err)
		}
	}
	slog.Info("所有爬取任務處理完畢")

	// 11. 在程式結束前，儲存儀表板的最終統計數據
	slog.Info("正在儲存儀表板統計數據...")
	if err := saveDashboardStats(db, dashboard); err != nil {
		slog.Warn("無法儲存儀表板統計數據", "error", err)
	}
	slog.Info("程式結束")
}

// startTaskDispatcher 作為任務的生產者，從資料庫批次獲取任務並發送到 channel
func startTaskDispatcher(ctx context.Context, db *sql.DB, jobChan chan<- Job) {
	slog.Info("任務分派器已啟動")
	defer slog.Info("任務分派器已關閉")

	ticker := time.NewTicker(2 * time.Second) // 每 2 秒輪詢一次資料庫
	defer ticker.Stop()

	const batchSize = 50 // 每次從資料庫獲取 50 個任務

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// 使用交易來獲取任務並將其標記為正在處理
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				slog.Error("分派器無法開始資料庫交易", "error", err)
				continue
			}

			rows, err := tx.QueryContext(ctx, "SELECT id, url, depth, retries FROM jobs WHERE status = 'queued' ORDER BY id ASC LIMIT ?", batchSize)
			if err != nil {
				slog.Error("分派器從資料庫獲取任務失敗", "error", err)
				tx.Rollback()
				continue
			}

			var jobsToDispatch []Job
			var jobIDs []interface{}
			for rows.Next() {
				var job Job
				if err := rows.Scan(&job.ID, &job.URL, &job.Depth, &job.Retries); err != nil {
					slog.Error("分派器掃描任務失敗", "error", err)
					continue // 跳過此行
				}
				jobsToDispatch = append(jobsToDispatch, job)
				jobIDs = append(jobIDs, job.ID)
			}
			rows.Close() // 在同一個交易中執行下一個查詢前，務必關閉 rows

			if len(jobsToDispatch) == 0 {
				tx.Rollback() // 沒有找到任務，回滾交易並等待下一次輪詢
				continue
			}

			// 將獲取到的任務標記為 'processing'，以防被其他分派器（如果未來擴展）重複獲取
			query := "UPDATE jobs SET status = 'processing' WHERE id IN (?" + strings.Repeat(",?", len(jobIDs)-1) + ")"
			_, err = tx.ExecContext(ctx, query, jobIDs...)
			if err != nil {
				slog.Error("分派器更新任務狀態為 'processing' 失敗", "error", err)
				tx.Rollback()
				continue
			}

			if err := tx.Commit(); err != nil {
				slog.Error("分派器提交資料庫交易失敗", "error", err)
				continue
			}

			slog.Debug("分派器獲取到新任務", "count", len(jobsToDispatch))
			// 將任務發送到 channel
			for _, job := range jobsToDispatch {
				jobChan <- job
			}
		}
	}
}

// loadConfig reads configuration from a YAML file and sets defaults.
func loadConfig(path string) (*Config, error) {
	// Set default values
	config := &Config{
		MaxDepth:       1,
		Workers:        5,
		UrlsFile:       "urls.txt",
		UserAgentsFile: "user_agents.txt",
		ProxyFile:      "proxies.txt",
		MinDelay:       0,
		MaxDelay:       0,
		RequeueFailed:  false,
		MaxRequeues:    3,
		LogLevel:       "info",
		DatabasePath:   "crawler.db",
		ExtractionRules: map[string]ExtractionRule{
			"title": {Selector: "title"},
		},
		JSRenderPatterns: []string{},
		JSRenderTimeout:  5 * time.Second,
	}

	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			slog.Warn("設定檔不存在，將使用預設值", "path", path)
			return config, nil
		}
		return nil, fmt.Errorf("無法讀取設定檔: %w", err)
	}

	err = yaml.Unmarshal(data, config)
	return config, err
}

// readLinesFromFile 從指定的檔案路徑讀取行，每行一個條目
func readLinesFromFile(filePath string) ([]string, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return nil, fmt.Errorf("無法開啟檔案 %s: %w", filePath, err)
	}
	defer file.Close()

	var lines []string
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := scanner.Text()
		// 忽略空行
		if line != "" {
			lines = append(lines, line)
		}
	}

	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("讀取檔案時發生錯誤: %w", err)
	}

	return lines, nil
}

// initDB 初始化 SQLite 資料庫並建立所需的資料表
func initDB(filepath string) (*sql.DB, error) {
	db, err := sql.Open("sqlite3", filepath)
	if err != nil {
		return nil, err
	}

	sqlStmt := `
	CREATE TABLE IF NOT EXISTS results (
		id INTEGER NOT NULL PRIMARY KEY AUTOINCREMENT,
		url TEXT NOT NULL UNIQUE,
		data TEXT,
		links TEXT,
		error TEXT,
		crawled_at DATETIME DEFAULT CURRENT_TIMESTAMP
	);
	CREATE TABLE IF NOT EXISTS jobs (
		id INTEGER NOT NULL PRIMARY KEY AUTOINCREMENT,
		url TEXT NOT NULL UNIQUE,
		depth INTEGER NOT NULL,
		retries INTEGER NOT NULL,
		status TEXT NOT NULL DEFAULT 'queued' -- queued, processing, failed, done
	);
	CREATE TABLE IF NOT EXISTS dashboard_stats (
		id INTEGER PRIMARY KEY CHECK (id = 1), -- 確保只有一行
		success_count INTEGER NOT NULL DEFAULT 0,
		error_count INTEGER NOT NULL DEFAULT 0,
		jobs_completed INTEGER NOT NULL DEFAULT 0
	);
	-- 如果統計表是空的，則初始化第一行
	INSERT OR IGNORE INTO dashboard_stats (id) VALUES (1);
	`
	_, err = db.Exec(sqlStmt)
	if err != nil {
		return nil, fmt.Errorf("無法建立資料表: %w", err)
	}
	return db, nil
}

// saveResultToDB 將單一的 Result 物件儲存到資料庫
func saveResultToDB(stmt *sql.Stmt, result Result) error {
	// 使用傳入的、已準備好的語句來執行操作

	linksStr := strings.Join(result.Links, "\n")
	var errorStr string
	if result.Err != nil {
		errorStr = result.Err.Error()
	}

	// 將 Data map 序列化為 JSON 字串
	var dataJSON []byte
	var err error
	if result.Data != nil {
		dataJSON, err = json.Marshal(result.Data)
		if err != nil {
			return fmt.Errorf("無法將結果資料序列化為 JSON: %w", err)
		}
	}

	_, err = stmt.Exec(result.URL, string(dataJSON), linksStr, errorStr)
	return err
}

// IIf is a utility function for inline conditional expressions.
func IIf[T any](condition bool, trueVal, falseVal T) T {
	if condition {
		return trueVal
	}
	return falseVal
}

// loadDashboardStats 從資料庫載入儀表板的歷史統計數據
func loadDashboardStats(db *sql.DB) (StatsPayload, error) {
	var stats StatsPayload
	row := db.QueryRow("SELECT success_count, error_count, jobs_completed FROM dashboard_stats WHERE id = 1")
	err := row.Scan(&stats.SuccessCount, &stats.ErrorCount, &stats.JobsCompleted)
	// 如果找不到行（例如第一次運行），sql.ErrNoRows 是正常情況，直接返回零值即可
	if err != nil && err != sql.ErrNoRows {
		return StatsPayload{}, fmt.Errorf("查詢統計數據失敗: %w", err)
	}
	return stats, nil
}

// saveDashboardStats 將儀表板的最終統計數據儲存到資料庫
func saveDashboardStats(db *sql.DB, d *Dashboard) error {
	stats := d.GetStats()
	stmt, err := db.Prepare("UPDATE dashboard_stats SET success_count = ?, error_count = ?, jobs_completed = ? WHERE id = 1")
	if err != nil {
		return fmt.Errorf("準備更新語句失敗: %w", err)
	}
	defer stmt.Close()

	_, err = stmt.Exec(stats.SuccessCount, stats.ErrorCount, stats.JobsCompleted)
	return err
}
