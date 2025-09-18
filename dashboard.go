package main

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"sync"

	"github.com/gorilla/websocket"

	_ "embed"
)

const maxRecentLogs = 20

//go:embed index.html
var indexHTML []byte

// StatsPayload 是透過 WebSocket 傳送的資料結構
type StatsPayload struct {
	JobsQueued    int      `json:"jobsQueued"`
	JobsCompleted int      `json:"jobsCompleted"`
	SuccessCount  int      `json:"successCount"`
	ErrorCount    int      `json:"errorCount"`
	RecentLogs    []string `json:"recentLogs"`
	Paused        bool     `json:"paused"`
	ActiveWorkers int      `json:"activeWorkers"`
	TargetWorkers int      `json:"targetWorkers"`
}

// Dashboard 管理儀表板的狀態和 WebSocket 連接
type Dashboard struct {
	mu             sync.Mutex
	stats          StatsPayload
	clients        map[*websocket.Conn]bool
	broadcastChan  chan []byte
	upgrader       websocket.Upgrader
	crawlerState   *CrawlerState
	getWorkerState func() (active, target int)
}

// NewDashboard 建立一個新的 Dashboard 實例
func NewDashboard(initialStats StatsPayload, crawlerState *CrawlerState, getWorkerState func() (int, int)) *Dashboard {
	// 儀表板啟動時，日誌總是從零開始，但佇列計數由呼叫者提供
	initialStats.RecentLogs = make([]string, 0, maxRecentLogs) // 清空日誌

	return &Dashboard{
		stats:          initialStats,
		crawlerState:   crawlerState,
		getWorkerState: getWorkerState,
		clients:        make(map[*websocket.Conn]bool),
		broadcastChan:  make(chan []byte, 100),
		upgrader: websocket.Upgrader{
			CheckOrigin: func(r *http.Request) bool {
				return true // 允許所有來源的連接
			},
		},
	}
}

// Run 啟動儀表板的廣播迴圈
func (d *Dashboard) Run() {
	for data := range d.broadcastChan {
		// 鎖定並複製客戶端列表，然後立即解鎖，以避免在 I/O 操作期間持有鎖。
		// 這樣可以防止一個慢速客戶端阻塞對所有其他客戶端的廣播。
		d.mu.Lock()
		clientsSnapshot := make([]*websocket.Conn, 0, len(d.clients))
		for client := range d.clients {
			clientsSnapshot = append(clientsSnapshot, client)
		}
		d.mu.Unlock()

		// 迭代客戶端快照並發送訊息。這一步驟不持有鎖。
		for _, client := range clientsSnapshot {
			// gorilla/websocket 的連線只允許一個併發的寫入者。
			// 由於只有這個 Run goroutine 在寫入，所以這是安全的。
			if err := client.WriteMessage(websocket.TextMessage, data); err != nil {
				// 如果寫入失敗，我們假設連線已斷開。
				// 再次獲取鎖以安全地從主列表中移除該客戶端。
				slog.Warn("儀表板 WebSocket 寫入錯誤，將移除此客戶端", "error", err, "client_addr", client.RemoteAddr())
				d.mu.Lock()
				// 移除前先關閉連線，然後從 map 中刪除。
				// ServeWS 中的 defer 也會嘗試這樣做，但重複操作是安全的。
				client.Close()
				delete(d.clients, client)
				d.mu.Unlock()
			}
		}
	}
}

// ServeHome 處理根路徑請求，提供 index.html
func (d *Dashboard) ServeHome(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Write(indexHTML)
}

// ServeWS 處理 WebSocket 連接請求
func (d *Dashboard) ServeWS(w http.ResponseWriter, r *http.Request) {
	conn, err := d.upgrader.Upgrade(w, r, nil)
	if err != nil {
		slog.Warn("儀表板 WebSocket 升級失敗", "error", err)
		return
	}

	d.mu.Lock()
	d.clients[conn] = true
	d.mu.Unlock()

	// 當此函式結束時 (即客戶端斷線時)，清理客戶端
	defer func() {
		d.mu.Lock()
		delete(d.clients, conn)
		d.mu.Unlock()
		conn.Close()
	}()

	// 當客戶端連接時，立即傳送一次當前狀態
	d.broadcast()

	// 保持連線開啟並偵測客戶端是否關閉。
	// 我們不需要從客戶端讀取任何訊息，但這個迴圈是必要的。
	// 當客戶端斷線時，ReadMessage 會返回一個錯誤，從而結束此函式並觸發 defer。
	for {
		if _, _, err := conn.ReadMessage(); err != nil {
			break
		}
	}
}

// AddJob 增加一個待處理任務的計數
func (d *Dashboard) AddJob() {
	d.mu.Lock()
	d.stats.JobsQueued++
	d.mu.Unlock()
	d.broadcast()
}

// CompleteJob 處理一個已完成的任務，更新統計數據
func (d *Dashboard) CompleteJob(result Result) {
	d.mu.Lock()
	d.stats.JobsQueued--
	d.stats.JobsCompleted++

	var logMsg string
	if result.Err != nil {
		d.stats.ErrorCount++
		logMsg = fmt.Sprintf("錯誤: %s (%v)", result.URL, result.Err)
	} else {
		d.stats.SuccessCount++
		// 嘗試從提取的資料中獲取標題，以提供更清晰的日誌
		title, ok := result.Data["title"]
		if !ok || title == "" {
			title = "[無標題]"
		}
		logMsg = fmt.Sprintf("成功: %s - %s", result.URL, title)
	}

	// 將新日誌添加到列表頂部
	d.stats.RecentLogs = append([]string{logMsg}, d.stats.RecentLogs...)
	if len(d.stats.RecentLogs) > maxRecentLogs {
		d.stats.RecentLogs = d.stats.RecentLogs[:maxRecentLogs]
	}

	d.mu.Unlock()
	d.broadcast()
}

// GetStats 安全地獲取當前的統計數據副本
func (d *Dashboard) GetStats() StatsPayload {
	d.mu.Lock()
	defer d.mu.Unlock()
	// 返回一個副本以確保線程安全
	statsCopy := d.stats
	statsCopy.RecentLogs = nil // 儲存時不需要日誌
	return statsCopy
}

// broadcast 將當前狀態序列化為 JSON 並發送到廣播通道
func (d *Dashboard) broadcast() {
	// 1. 先獲取外部狀態，以縮短儀表板自身鎖定的時間
	isPaused := d.crawlerState.IsPaused()
	active, target := d.getWorkerState()

	// 2. 鎖定，僅為了安全地複製儀表板的內部狀態
	d.mu.Lock()
	// 複製一份 stats，避免在序列化時發生競爭
	statsCopy := d.stats
	statsCopy.RecentLogs = make([]string, len(d.stats.RecentLogs))
	copy(statsCopy.RecentLogs, d.stats.RecentLogs)
	d.mu.Unlock()

	// 3. 將先前獲取的外部狀態填充到副本中
	statsCopy.Paused = isPaused
	statsCopy.ActiveWorkers = active
	statsCopy.TargetWorkers = target

	data, err := json.Marshal(statsCopy)
	if err != nil {
		slog.Error("儀表板 JSON 序列化失敗", "error", err)
		return
	}

	// 使用非阻塞發送，以防通道已滿
	select {
	case d.broadcastChan <- data:
	default:
		slog.Warn("儀表板廣播通道已滿，丟棄一條更新")
	}
}
