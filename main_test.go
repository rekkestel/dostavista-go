package main

import (
	"compress/gzip"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
)

func newTestRig(t *testing.T) (Config, *Storage, *TelegramBot, *WebServer) {
	t.Helper()
	cfg := Config{
		BotToken:       "12345:TEST",
		AdminIDs:       map[int64]bool{1001: true, 1002: true},
		DefaultRefCode: "7TFNENS",
		MiniAppURL:     "https://demo.bothost.ru/",
		PublicURL:      "https://demo.bothost.ru",
		BotMode:        "polling",
		Port:           "3000",
		DataPath:       filepath.Join(t.TempDir(), "data.json"),
		WebhookSecret:  "testsecret",
	}
	var ws *WebServer
	st := NewStorage(cfg.DataPath, cfg.DefaultRefCode, cfg.MiniAppURL, func() {
		if ws != nil {
			_ = ws.RebuildHTML()
		}
	})
	t.Cleanup(st.Close)

	bot := NewTelegramBot(cfg, st)
	var err error
	ws, err = NewWebServer(cfg, st, bot)
	if err != nil {
		t.Fatalf("NewWebServer failed: %v", err)
	}
	return cfg, st, bot, ws
}

func TestStorageAndMiniAppURL(t *testing.T) {
	_, st, _, _ := newTestRig(t)

	st.RegisterUser(101, "teen14", "Иван Петров")
	st.MarkReachedRef(101)
	total, reached := st.GetStats()
	if total != 1 || reached != 1 {
		t.Fatalf("expected 1/1 stats, got %d/%d", total, reached)
	}

	gotURL := st.BuildMiniAppURL()
	if gotURL != "https://demo.bothost.ru/?ref=7TFNENS" {
		t.Fatalf("unexpected url: %s", gotURL)
	}

	st.SetRefCode("FAST99")
	if got := st.BuildMiniAppURL(); got != "https://demo.bothost.ru/?ref=FAST99" {
		t.Fatalf("unexpected updated url: %s", got)
	}
}

func TestWebServerGzipAndDynamicRefInjection(t *testing.T) {
	_, st, _, ws := newTestRig(t)
	handler := ws.Handler()

	// 1. Gzip single-bundle HTML response
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("Accept-Encoding", "gzip")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if rec.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("expected gzip encoding, got %q", rec.Header().Get("Content-Encoding"))
	}
	gr, err := gzip.NewReader(rec.Body)
	if err != nil {
		t.Fatalf("gzip reader err: %v", err)
	}
	bodyBytes, _ := io.ReadAll(gr)
	_ = gr.Close()
	body := string(bodyBytes)

	if !strings.Contains(body, `window.__INIT_REF_CODE__="7TFNENS"`) {
		t.Fatalf("expected injected initial ref code in bundled HTML")
	}
	if !strings.Contains(body, "<style>") || !strings.Contains(body, "XLSX Design System") {
		t.Fatalf("expected inlined CSS inside HTML bundle")
	}
	if strings.Contains(body, "fonts.googleapis.com") {
		t.Fatalf("blocking Google Fonts stylesheet should be removed for max speed")
	}

	// 2. Dynamic ref update triggers immediate HTML cache rebuild
	st.SetRefCode("TURBO77")
	req2 := httptest.NewRequest(http.MethodGet, "/", nil)
	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, req2)
	if !strings.Contains(rec2.Body.String(), `window.__INIT_REF_CODE__="TURBO77"`) {
		t.Fatalf("expected rebuilt HTML with TURBO77")
	}

	// 3. Health and config JSON endpoints
	recCfg := httptest.NewRecorder()
	handler.ServeHTTP(recCfg, httptest.NewRequest(http.MethodGet, "/api/config", nil))
	var cfgResp map[string]string
	if err := json.Unmarshal(recCfg.Body.Bytes(), &cfgResp); err != nil || cfgResp["ref_code"] != "TURBO77" {
		t.Fatalf("unexpected /api/config response: %s", recCfg.Body.String())
	}

	recHealth := httptest.NewRecorder()
	handler.ServeHTTP(recHealth, httptest.NewRequest(http.MethodGet, "/health", nil))
	if recHealth.Code != http.StatusOK || !strings.Contains(recHealth.Body.String(), `"engine":"go"`) {
		t.Fatalf("unexpected /health response: %d %s", recHealth.Code, recHealth.Body.String())
	}
}

func TestWebhookSecretValidation(t *testing.T) {
	cfg, _, _, ws := newTestRig(t)
	handler := ws.Handler()

	badReq := httptest.NewRequest(http.MethodPost, "/tg/webhook", strings.NewReader(`{"update_id":1}`))
	badRec := httptest.NewRecorder()
	handler.ServeHTTP(badRec, badReq)
	if badRec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for missing webhook secret, got %d", badRec.Code)
	}

	okReq := httptest.NewRequest(http.MethodPost, "/tg/webhook", strings.NewReader(`{"update_id":2}`))
	okReq.Header.Set("X-Telegram-Bot-Api-Secret-Token", cfg.WebhookSecret)
	okRec := httptest.NewRecorder()
	handler.ServeHTTP(okRec, okReq)
	if okRec.Code != http.StatusOK {
		t.Fatalf("expected 200 for valid webhook secret, got %d", okRec.Code)
	}
}

func TestAdminPanelAndStats(t *testing.T) {
	_, st, bot, _ := newTestRig(t)

	if !bot.isAdmin(1001) || !bot.isAdmin(1002) || bot.isAdmin(9999) {
		t.Fatalf("unexpected admin check behavior")
	}

	st.RegisterUser(2001, "courier14", "Алексей")
	st.MarkReachedRef(2001)
	st.RegisterUser(2002, "", "Максим")

	summary := bot.renderAdminSummary()
	if !strings.Contains(summary, "7TFNENS") || !strings.Contains(summary, "50.0%") {
		t.Fatalf("unexpected admin summary: %s", summary)
	}

	details := bot.renderDetailedStats()
	if !strings.Contains(details, "@courier14") || !strings.Contains(details, "Максим") {
		t.Fatalf("expected recent users in detailed stats: %s", details)
	}
}
