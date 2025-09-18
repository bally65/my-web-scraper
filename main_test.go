package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/chromedp/chromedp"
)

func TestScrapePage(t *testing.T) {
	// --- 測試設定 ---

	// 用於測試的 HTML 內容
	const staticHTML = `
	<!DOCTYPE html>
	<html>
	<head><title>Static Title</title></head>
	<body>
		<h1>Hello</h1>
		<a href="/page2">Internal Link</a>
		<a href="https://example.com">External Link</a>
	</body>
	</html>`

	const dynamicHTML = `
	<!DOCTYPE html>
	<html>
	<head><title>Initial Title</title></head>
	<body>
		<h1 id="header">Loading...</h1>
		<a href="/page3">Another Link</a>
		<script>
			setTimeout(() => {
				document.title = "Dynamic Title";
				document.getElementById("header").innerText = "Content Loaded!";
			}, 50); // 50ms 延遲以模擬 JS 執行
		</script>
	</body>
	</html>`

	const serverErrorHTML = `Internal Server Error`

	// 建立一個模擬 HTTP 伺服器
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/static":
			w.Header().Set("Content-Type", "text/html")
			fmt.Fprint(w, staticHTML)
		case "/dynamic":
			w.Header().Set("Content-Type", "text/html")
			fmt.Fprint(w, dynamicHTML)
		case "/error":
			w.WriteHeader(http.StatusInternalServerError)
			fmt.Fprint(w, serverErrorHTML)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	// 為測試定義提取規則
	rules := map[string]ExtractionRule{
		"title":  {Selector: "title"},
		"header": {Selector: "h1"},
	}

	// 用於測試的標準 HTTP 客戶端
	client := http.DefaultClient

	// --- 測試案例 ---

	t.Run("HTTP Path - Success", func(t *testing.T) {
		// 對於 HTTP 路徑，browserCtx 可以是 background context
		result, err := scrapePage(context.Background(), client, server.URL+"/static", time.Time{}, rules, false, 0)

		if err != nil {
			t.Fatalf("預期沒有錯誤，但得到: %v", err)
		}

		expectedTitle := "Static Title"
		if result.Data["title"] != expectedTitle {
			t.Errorf("預期標題是 '%s'，但得到 '%s'", expectedTitle, result.Data["title"])
		}

		expectedLinks := 1
		if len(result.Links) != expectedLinks {
			t.Errorf("預期 %d 個連結，但得到 %d 個", expectedLinks, len(result.Links))
		}

		// 檢查連結是否正確 (相對於伺服器 URL 解析)
		expectedLinkURL := server.URL + "/page2"
		if len(result.Links) > 0 && result.Links[0] != expectedLinkURL {
			t.Errorf("預期連結是 '%s'，但得到 '%s'", expectedLinkURL, result.Links[0])
		}
	})

	t.Run("HTTP Path - Server Error", func(t *testing.T) {
		// 我們預期這會在重試後失敗
		_, err := scrapePage(context.Background(), client, server.URL+"/error", time.Time{}, rules, false, 0)
		if err == nil {
			t.Fatal("預期 500 狀態碼會產生錯誤，但得到 nil")
		}

		if !strings.Contains(err.Error(), "所有 3 次重試均失敗") {
			t.Errorf("預期錯誤訊息包含重試失敗，但得到: %v", err)
		}
	})

	t.Run("Chromedp Path - Success", func(t *testing.T) {
		// 設定 chromedp context
		opts := append(chromedp.DefaultExecAllocatorOptions[:], chromedp.Flag("headless", true))
		allocCtx, cancelAlloc := chromedp.NewExecAllocator(context.Background(), opts...)
		defer cancelAlloc()

		browserCtx, cancelBrowser := chromedp.NewContext(allocCtx)
		defer cancelBrowser()

		// 我們需要執行一個空任務來啟動瀏覽器
		if err := chromedp.Run(browserCtx); err != nil {
			t.Fatalf("無法啟動瀏覽器: %v", err)
		}

		result, err := scrapePage(browserCtx, client, server.URL+"/dynamic", time.Time{}, rules, true, 5*time.Second)

		if err != nil {
			t.Fatalf("預期沒有錯誤，但得到: %v", err)
		}

		// 關鍵斷言：我們應該得到 JS 執行後的標題
		expectedTitle := "Dynamic Title"
		if result.Data["title"] != expectedTitle {
			t.Errorf("預期動態標題是 '%s'，但得到 '%s'", expectedTitle, result.Data["title"])
		}

		expectedHeader := "Content Loaded!"
		if result.Data["header"] != expectedHeader {
			t.Errorf("預期動態標頭是 '%s'，但得到 '%s'", expectedHeader, result.Data["header"])
		}
	})
}
