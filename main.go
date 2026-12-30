package main

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// ============================================================================
// Configuration
// ============================================================================

type Config struct {
	BotToken       string
	AdminIDs       map[int64]bool
	DefaultRefCode string
	MiniAppURL     string
	PublicURL      string
	BotMode        string // auto | polling | webhook
	Port           string
	DataPath       string
	WebhookSecret  string
}

func loadDotEnv(path string) {
	f, err := os.Open(path)
	if err != nil {
		return
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		key := strings.TrimSpace(k)
		val := strings.Trim(strings.TrimSpace(v), `"'`)
		if key != "" && os.Getenv(key) == "" {
			_ = os.Setenv(key, val)
		}
	}
}

func LoadConfig() (Config, error) {
	loadDotEnv(".env")

	token := strings.TrimSpace(os.Getenv("BOT_TOKEN"))
	if token == "" {
		return Config{}, errors.New("BOT_TOKEN не задан в переменных окружения или .env")
	}

	adminRaw := strings.TrimSpace(os.Getenv("ADMIN_IDS"))
	if adminRaw == "" {
		adminRaw = strings.TrimSpace(os.Getenv("ADMIN_ID"))
	}
	admins := make(map[int64]bool)
	for _, part := range strings.Split(adminRaw, ",") {
		p := strings.TrimSpace(part)
		if p == "" {
			continue
		}
		id, err := strconv.ParseInt(p, 10, 64)
		if err != nil {
			return Config{}, errors.New("некорректный ADMIN_IDS: " + p)
		}
		admins[id] = true
	}

	refCode := strings.TrimSpace(os.Getenv("DEFAULT_REF_CODE"))
	if refCode == "" {
		refCode = "7TFNENS"
	}

	publicURL := strings.TrimRight(strings.TrimSpace(os.Getenv("PUBLIC_URL")), "/")
	if publicURL == "" {
		for _, envName := range []string{"BOTHOST_URL", "APP_URL", "WEBHOOK_URL", "RENDER_EXTERNAL_URL"} {
			if candidate := strings.TrimRight(strings.TrimSpace(os.Getenv(envName)), "/"); candidate != "" {
				publicURL = candidate
				break
			}
		}
	}

	miniAppURL := strings.TrimSpace(os.Getenv("MINI_APP_URL"))
	if miniAppURL == "" && strings.HasPrefix(publicURL, "https://") {
		miniAppURL = publicURL + "/"
	}

	botMode := strings.ToLower(strings.TrimSpace(os.Getenv("BOT_MODE")))
	if botMode != "webhook" && botMode != "polling" {
		botMode = "auto"
	}

	port := strings.TrimSpace(os.Getenv("PORT"))
	if port == "" {
		port = "3000"
	}

	dataPath := strings.TrimSpace(os.Getenv("DATA_PATH"))
	if dataPath == "" {
		if info, err := os.Stat("/app/data"); err == nil && info.IsDir() {
			dataPath = "/app/data/data.json"
		} else {
			dataPath = filepath.Join(".", "data.json")
		}
	}

	sum := sha256.Sum256([]byte("dostavista_fast:" + token))
	secret := hex.EncodeToString(sum[:16])

	return Config{
		BotToken:       token,
		AdminIDs:       admins,
		DefaultRefCode: refCode,
		MiniAppURL:     miniAppURL,
		PublicURL:      publicURL,
		BotMode:        botMode,
		Port:           port,
		DataPath:       dataPath,
		WebhookSecret:  secret,
	}, nil
}

// ============================================================================
// In-Memory Storage + Background Atomic Disk Persistence
// ============================================================================

type UserRecord struct {
	Username   string `json:"username,omitempty"`
	FullName   string `json:"full_name"`
	ReachedRef bool   `json:"reached_ref"`
	JoinedAt   int64  `json:"joined_at,omitempty"`
}

type PersistedData struct {
	RefCode    string                `json:"ref_code"`
	MiniAppURL string                `json:"mini_app_url"`
	Users      map[int64]*UserRecord `json:"users"`
}

type Storage struct {
	mu             sync.RWMutex
	path           string
	defaultRefCode string
	defaultMiniURL string
	data           PersistedData
	fsm            map[int64]string
	saveSignal     chan struct{}
	stopCh         chan struct{}
	doneCh         chan struct{}
	onChange       func()
}

func NewStorage(path, defaultRef, defaultMiniURL string, onChange func()) *Storage {
	s := &Storage{
		path:           path,
		defaultRefCode: defaultRef,
		defaultMiniURL: strings.TrimSpace(defaultMiniURL),
		data: PersistedData{
			RefCode:    defaultRef,
			MiniAppURL: strings.TrimSpace(defaultMiniURL),
			Users:      make(map[int64]*UserRecord),
		},
		fsm:        make(map[int64]string),
		saveSignal: make(chan struct{}, 1),
		stopCh:     make(chan struct{}),
		doneCh:     make(chan struct{}),
		onChange:   onChange,
	}
	s.load()
	go s.saveLoop()
	return s
}

func (s *Storage) load() {
	raw, err := os.ReadFile(s.path)
	if err != nil {
		return
	}
	var parsed PersistedData
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return
	}
	if parsed.RefCode != "" {
		s.data.RefCode = parsed.RefCode
	}
	if parsed.MiniAppURL != "" {
		s.data.MiniAppURL = parsed.MiniAppURL
	}
	if parsed.Users != nil {
		s.data.Users = parsed.Users
	}
}

func (s *Storage) scheduleSave() {
	select {
	case s.saveSignal <- struct{}{}:
	default:
	}
}

func (s *Storage) saveLoop() {
	defer close(s.doneCh)
	var timer *time.Timer
	var timerC <-chan time.Time

	for {
		select {
		case <-s.saveSignal:
			if timer == nil {
				timer = time.NewTimer(250 * time.Millisecond)
				timerC = timer.C
			}
		case <-timerC:
			timer = nil
			timerC = nil
			_ = s.flushNow()
		case <-s.stopCh:
			if timer != nil {
				timer.Stop()
			}
			_ = s.flushNow()
			return
		}
	}
}

func (s *Storage) flushNow() error {
	s.mu.RLock()
	snapshot := PersistedData{
		RefCode:    s.data.RefCode,
		MiniAppURL: s.data.MiniAppURL,
		Users:      make(map[int64]*UserRecord, len(s.data.Users)),
	}
	for k, v := range s.data.Users {
		copyRec := *v
		snapshot.Users[k] = &copyRec
	}
	s.mu.RUnlock()

	raw, err := json.MarshalIndent(snapshot, "", "  ")
	if err != nil {
		return err
	}

	dir := filepath.Dir(s.path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, "data-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	return os.Rename(tmpName, s.path)
}

func (s *Storage) Close() {
	close(s.stopCh)
	<-s.doneCh
}

func (s *Storage) RegisterUser(userID int64, username, fullName string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if existing, ok := s.data.Users[userID]; ok {
		if existing.Username == username && existing.FullName == fullName {
			return
		}
		existing.Username = username
		existing.FullName = fullName
	} else {
		s.data.Users[userID] = &UserRecord{
			Username: username,
			FullName: fullName,
			JoinedAt: time.Now().Unix(),
		}
	}
	s.scheduleSave()
}

func (s *Storage) MarkReachedRef(userID int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rec, ok := s.data.Users[userID]; ok {
		if rec.ReachedRef {
			return
		}
		rec.ReachedRef = true
		s.scheduleSave()
	}
}

func (s *Storage) GetRefCode() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.data.RefCode == "" {
		return s.defaultRefCode
	}
	return s.data.RefCode
}

func (s *Storage) SetRefCode(code string) {
	s.mu.Lock()
	s.data.RefCode = strings.TrimSpace(code)
	s.mu.Unlock()
	s.scheduleSave()
	if s.onChange != nil {
		s.onChange()
	}
}

func (s *Storage) GetMiniAppURL() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.data.MiniAppURL != "" {
		return s.data.MiniAppURL
	}
	return s.defaultMiniURL
}

func (s *Storage) SetMiniAppURL(raw string) {
	s.mu.Lock()
	s.data.MiniAppURL = strings.TrimSpace(raw)
	s.mu.Unlock()
	s.scheduleSave()
}

func (s *Storage) BuildMiniAppURL() string {
	base := s.GetMiniAppURL()
	if !strings.HasPrefix(base, "https://") {
		return ""
	}
	u, err := url.Parse(base)
	if err != nil {
		return ""
	}
	q := u.Query()
	q.Set("ref", s.GetRefCode())
	u.RawQuery = q.Encode()
	return u.String()
}

func (s *Storage) GetStats() (total int, reached int) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	total = len(s.data.Users)
	for _, u := range s.data.Users {
		if u.ReachedRef {
			reached++
		}
	}
	return total, reached
}

type recentUser struct {
	ID         int64
	Username   string
	FullName   string
	ReachedRef bool
	JoinedAt   int64
}

func (s *Storage) GetRecentUsers(limit int) []recentUser {
	s.mu.RLock()
	defer s.mu.RUnlock()
	items := make([]recentUser, 0, len(s.data.Users))
	for id, u := range s.data.Users {
		items = append(items, recentUser{
			ID:         id,
			Username:   u.Username,
			FullName:   u.FullName,
			ReachedRef: u.ReachedRef,
			JoinedAt:   u.JoinedAt,
		})
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].JoinedAt != items[j].JoinedAt {
			return items[i].JoinedAt > items[j].JoinedAt
		}
		return items[i].ID > items[j].ID
	})
	if len(items) > limit {
		items = items[:limit]
	}
	return items
}

func (s *Storage) GetAllUserIDs() []int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ids := make([]int64, 0, len(s.data.Users))
	for id := range s.data.Users {
		ids = append(ids, id)
	}
	return ids
}

func (s *Storage) GetState(userID int64) string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.fsm[userID]
}

func (s *Storage) SetState(userID int64, st string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if st == "" {
		delete(s.fsm, userID)
	} else {
		s.fsm[userID] = st
	}
}

// ============================================================================
// Telegram Bot Engine + Admin Panel
// ============================================================================

type TGUser struct {
	ID        int64  `json:"id"`
	Username  string `json:"username"`
	FirstName string `json:"first_name"`
	LastName  string `json:"last_name"`
}

func (u *TGUser) FullName() string {
	if u == nil {
		return ""
	}
	if u.LastName != "" {
		return strings.TrimSpace(u.FirstName + " " + u.LastName)
	}
	return u.FirstName
}

type TGChat struct {
	ID int64 `json:"id"`
}

type TGMessage struct {
	MessageID int64   `json:"message_id"`
	From      *TGUser `json:"from"`
	Chat      TGChat  `json:"chat"`
	Text      string  `json:"text"`
}

type TGCallbackQuery struct {
	ID      string     `json:"id"`
	From    *TGUser    `json:"from"`
	Message *TGMessage `json:"message"`
	Data    string     `json:"data"`
}

type TGUpdate struct {
	UpdateID      int64            `json:"update_id"`
	Message       *TGMessage       `json:"message"`
	CallbackQuery *TGCallbackQuery `json:"callback_query"`
}

type WebAppInfo struct {
	URL string `json:"url"`
}

type InlineButton struct {
	Text         string      `json:"text"`
	URL          string      `json:"url,omitempty"`
	CallbackData string      `json:"callback_data,omitempty"`
	WebApp       *WebAppInfo `json:"web_app,omitempty"`
}

type InlineMarkup struct {
	InlineKeyboard [][]InlineButton `json:"inline_keyboard"`
}

type TelegramBot struct {
	cfg       Config
	storage   *Storage
	client    *http.Client
	apiBase   string
	startedAt time.Time
	mode      string
}

func NewTelegramBot(cfg Config, storage *Storage) *TelegramBot {
	tr := &http.Transport{
		MaxIdleConns:        128,
		MaxIdleConnsPerHost: 64,
		IdleConnTimeout:     90 * time.Second,
		ForceAttemptHTTP2:   true,
		TLSClientConfig:     &tls.Config{MinVersion: tls.VersionTLS12},
	}
	return &TelegramBot{
		cfg:     cfg,
		storage: storage,
		client: &http.Client{
			Transport: tr,
			Timeout:   65 * time.Second,
		},
		apiBase:   "https://api.telegram.org/bot" + cfg.BotToken + "/",
		startedAt: time.Now(),
		mode:      "polling",
	}
}

func (b *TelegramBot) call(ctx context.Context, method string, payload any, out any) error {
	var body io.Reader
	if payload != nil {
		raw, err := json.Marshal(payload)
		if err != nil {
			return err
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, b.apiBase+method, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := b.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	respBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}

	var envelope struct {
		OK          bool            `json:"ok"`
		Description string          `json:"description"`
		Result      json.RawMessage `json:"result"`
	}
	if err := json.Unmarshal(respBytes, &envelope); err != nil {
		return fmt.Errorf("%s invalid JSON (%d): %w", method, resp.StatusCode, err)
	}
	if !envelope.OK {
		return fmt.Errorf("%s error: %s", method, envelope.Description)
	}
	if out != nil && len(envelope.Result) > 0 {
		return json.Unmarshal(envelope.Result, out)
	}
	return nil
}

func (b *TelegramBot) SyncMenuButton(ctx context.Context) {
	u := b.storage.BuildMiniAppURL()
	var payload map[string]any
	if u != "" {
		payload = map[string]any{
			"menu_button": map[string]any{
				"type":    "web_app",
				"text":    "Гайд 14+ и код",
				"web_app": map[string]string{"url": u},
			},
		}
	} else {
		payload = map[string]any{
			"menu_button": map[string]any{"type": "default"},
		}
	}
	if err := b.call(ctx, "setChatMenuButton", payload, nil); err != nil {
		log.Printf("WARN setChatMenuButton: %v", err)
	}
}

func (b *TelegramBot) SetupMode(ctx context.Context) string {
	useWebhook := false
	if b.cfg.BotMode == "webhook" || (b.cfg.BotMode == "auto" && strings.HasPrefix(b.cfg.PublicURL, "https://")) {
		hookURL := b.cfg.PublicURL + "/tg/webhook"
		err := b.call(ctx, "setWebhook", map[string]any{
			"url":             hookURL,
			"secret_token":    b.cfg.WebhookSecret,
			"allowed_updates": []string{"message", "callback_query"},
		}, nil)
		if err == nil {
			b.mode = "webhook"
			useWebhook = true
			log.Printf("Telegram Bot mode: WEBHOOK (%s)", hookURL)
		} else {
			log.Printf("WARN setWebhook failed (%v), falling back to fast polling", err)
		}
	}
	if !useWebhook {
		_ = b.call(ctx, "deleteWebhook", map[string]any{"drop_pending_updates": false}, nil)
		b.mode = "polling"
		log.Printf("Telegram Bot mode: FAST LONG-POLLING")
	}
	return b.mode
}

func (b *TelegramBot) RunPolling(ctx context.Context) {
	var offset int64
	for {
		if ctx.Err() != nil {
			return
		}
		var updates []TGUpdate
		err := b.call(ctx, "getUpdates", map[string]any{
			"offset":          offset,
			"timeout":         50,
			"allowed_updates": []string{"message", "callback_query"},
		}, &updates)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("WARN polling error: %v", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(2 * time.Second):
			}
			continue
		}
		for _, upd := range updates {
			if upd.UpdateID >= offset {
				offset = upd.UpdateID + 1
			}
			u := upd
			go b.HandleUpdate(ctx, u)
		}
	}
}

func (b *TelegramBot) isAdmin(userID int64) bool {
	return b.cfg.AdminIDs[userID]
}

const (
	introText = "👋 <b>Работа курьером в Достависте (Dostavista)</b>\n\n" +
		"• Работа <b>официальная</b> — налог с неё платится автоматически.\n" +
		"• Работать можно <b>с 14 лет</b>.\n\n" +
		"<b>Доступные города:</b>\n" +
		"• <b>Новосибирск (и Новосибирская область)</b> — доступно для пеших курьеров и водителей на авто/грузовике, старт с 14 лет.\n" +
		"• Москва (и Московская область)\n" +
		"• Санкт-Петербург (и Ленинградская область)\n" +
		"• Екатеринбург\n" +
		"• Казань\n" +
		"• Краснодар\n" +
		"• Ростов-на-Дону\n" +
		"• Самара\n" +
		"• Уфа\n" +
		"• Омск\n" +
		"• Красноярск\n\n" +
		"Нажми кнопку ниже, чтобы открыть Mini App или скачать приложение 👇"

	appsText = "📲 <b>Скачай приложение «Dostavista — курьер»</b>\n\n" +
		"Выбери свой магазин приложений ниже.\n" +
		"Когда установишь, нажми <b>«Далее: гайд и реферальный код»</b>."

	guideText = "📖 <b>Гайд: что куда нажимать и как верифицироваться</b>\n\n" +
		"1️⃣ Открой приложение <b>Dostavista — курьер</b> и нажми <b>«Стать курьером» / «Регистрация»</b>.\n" +
		"2️⃣ Введи номер телефона и подтверди его кодом из СМС.\n" +
		"3️⃣ Выбери свой город и способ передвижения (пеший с 14 лет; авто/грузовик с 18 лет).\n" +
		"4️⃣ Пройди верификацию:\n" +
		"   • Загрузи фото паспорта (главная страница и прописка).\n" +
		"   • Сделай селфи с паспортом по подсказкам на экране.\n" +
		"   • Если тебе от 14 до 17 лет — прикрепи согласие от родителей (шаблон будет в приложении).\n" +
		"5️⃣ Подключи самозанятость (в приложении есть переход в «Мой налог» — налог будет списываться автоматически).\n" +
		"6️⃣ На этапе регистрации или в разделе <b>«Бонусы / Промокод»</b> обязательно введи мой реферальный код!\n\n" +
		"Нажми кнопку ниже, чтобы получить код 👇"
)

func (b *TelegramBot) webappRow() []InlineButton {
	if u := b.storage.BuildMiniAppURL(); u != "" {
		return []InlineButton{{
			Text:   "📱 Открыть Mini App (гайд и код)",
			WebApp: &WebAppInfo{URL: u},
		}}
	}
	return nil
}

func (b *TelegramBot) startKeyboard(isAdmin bool) InlineMarkup {
	var rows [][]InlineButton
	if row := b.webappRow(); row != nil {
		rows = append(rows, row)
	}
	rows = append(rows, []InlineButton{{Text: "✅ Понятно, перейти к приложению", CallbackData: "step_apps"}})
	if isAdmin {
		rows = append(rows, []InlineButton{{Text: "⚙️ Админ-панель", CallbackData: "admin_menu"}})
	}
	return InlineMarkup{InlineKeyboard: rows}
}

func (b *TelegramBot) appsKeyboard() InlineMarkup {
	rows := [][]InlineButton{
		{{Text: "📱 Google Play (Android)", URL: "https://play.google.com/store/apps/details?id=ru.dostavista.courier"}},
		{{Text: "🍏 App Store (iOS)", URL: "https://apps.apple.com/ru/app/dostavista-%D0%BA%D1%83%D1%80%D1%8C%D0%B5%D1%80/id1143281023"}},
		{{Text: "🇷🇺 RuStore (Android РФ)", URL: "https://www.rustore.ru/catalog/app/ru.dostavista.courier"}},
	}
	if row := b.webappRow(); row != nil {
		rows = append(rows, row)
	}
	rows = append(rows,
		[]InlineButton{{Text: "📖 Далее: гайд и реферальный код", CallbackData: "step_guide"}},
		[]InlineButton{{Text: "⬅️ Назад к условиям", CallbackData: "step_intro"}},
	)
	return InlineMarkup{InlineKeyboard: rows}
}

func (b *TelegramBot) guideKeyboard() InlineMarkup {
	rows := [][]InlineButton{
		{{Text: "🎁 Получить реферальный код", CallbackData: "step_ref"}},
	}
	if row := b.webappRow(); row != nil {
		rows = append(rows, row)
	}
	rows = append(rows, []InlineButton{{Text: "⬅️ Назад к ссылкам", CallbackData: "step_apps"}})
	return InlineMarkup{InlineKeyboard: rows}
}

func (b *TelegramBot) refKeyboard() InlineMarkup {
	rows := [][]InlineButton{
		{{Text: "💬 Написать мне (советы по работе)", URL: "https://t.me/Feexees"}},
	}
	if row := b.webappRow(); row != nil {
		rows = append(rows, row)
	}
	rows = append(rows,
		[]InlineButton{{Text: "📖 Перечитать гайд", CallbackData: "step_guide"}},
		[]InlineButton{{Text: "🏠 В начало", CallbackData: "step_intro"}},
	)
	return InlineMarkup{InlineKeyboard: rows}
}

func adminKeyboard() InlineMarkup {
	return InlineMarkup{
		InlineKeyboard: [][]InlineButton{
			{{Text: "🔑 Изменить реферальный код", CallbackData: "admin_set_ref"}},
			{{Text: "🌐 Указать URL Mini App", CallbackData: "admin_set_webapp"}},
			{{Text: "📊 Подробная статистика", CallbackData: "admin_stats"}},
			{{Text: "📢 Рассылка всем", CallbackData: "admin_broadcast"}},
			{{Text: "⬅️ Выйти в меню бота", CallbackData: "step_intro"}},
		},
	}
}

func adminCancelKeyboard() InlineMarkup {
	return InlineMarkup{
		InlineKeyboard: [][]InlineButton{
			{{Text: "❌ Отмена", CallbackData: "admin_menu"}},
		},
	}
}

func (b *TelegramBot) sendMessage(ctx context.Context, chatID int64, text string, html bool, markup *InlineMarkup) error {
	payload := map[string]any{
		"chat_id": chatID,
		"text":    text,
	}
	if html {
		payload["parse_mode"] = "HTML"
	}
	if markup != nil {
		payload["reply_markup"] = markup
	}
	return b.call(ctx, "sendMessage", payload, nil)
}

func (b *TelegramBot) editMessage(ctx context.Context, chatID, msgID int64, text string, html bool, markup *InlineMarkup) error {
	payload := map[string]any{
		"chat_id":    chatID,
		"message_id": msgID,
		"text":       text,
	}
	if html {
		payload["parse_mode"] = "HTML"
	}
	if markup != nil {
		payload["reply_markup"] = markup
	}
	return b.call(ctx, "editMessageText", payload, nil)
}

func (b *TelegramBot) answerCallback(ctx context.Context, cbID, text string, alert bool) {
	payload := map[string]any{
		"callback_query_id": cbID,
	}
	if text != "" {
		payload["text"] = text
	}
	if alert {
		payload["show_alert"] = true
	}
	_ = b.call(ctx, "answerCallbackQuery", payload, nil)
}

func escapeHTML(s string) string {
	r := strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;")
	return r.Replace(s)
}

func (b *TelegramBot) HandleUpdate(ctx context.Context, upd TGUpdate) {
	if upd.Message != nil {
		b.handleMessage(ctx, upd.Message)
	} else if upd.CallbackQuery != nil {
		b.handleCallback(ctx, upd.CallbackQuery)
	}
}

func (b *TelegramBot) handleMessage(ctx context.Context, msg *TGMessage) {
	if msg.From == nil {
		return
	}
	uid := msg.From.ID
	chatID := msg.Chat.ID
	text := strings.TrimSpace(msg.Text)

	if strings.HasPrefix(text, "/start") {
		b.storage.SetState(uid, "")
		b.storage.RegisterUser(uid, msg.From.Username, msg.From.FullName())
		kb := b.startKeyboard(b.isAdmin(uid))
		_ = b.sendMessage(ctx, chatID, introText, true, &kb)
		return
	}

	if strings.EqualFold(text, "/admin") && b.isAdmin(uid) {
		b.storage.SetState(uid, "")
		akb := adminKeyboard()
		_ = b.sendMessage(ctx, chatID, b.renderAdminSummary(), true, &akb)
		return
	}

	if !b.isAdmin(uid) {
		return
	}

	switch b.storage.GetState(uid) {
	case "wait_ref_code":
		if text == "" {
			_ = b.sendMessage(ctx, chatID, "Код не может быть пустым. Попробуй ещё раз:", false, nil)
			return
		}
		b.storage.SetRefCode(text)
		b.storage.SetState(uid, "")
		b.SyncMenuButton(ctx)
		akb := adminKeyboard()
		_ = b.sendMessage(ctx, chatID, "✅ Реферальный код обновлён на: <code>"+escapeHTML(text)+"</code>\n(Mini App обновлён автоматически)", true, &akb)

	case "wait_mini_app_url":
		if strings.EqualFold(text, "off") {
			b.storage.SetMiniAppURL("")
			b.storage.SetState(uid, "")
			b.SyncMenuButton(ctx)
			akb := adminKeyboard()
			_ = b.sendMessage(ctx, chatID, "✅ Кнопка Mini App отключена.", false, &akb)
			return
		}
		if !strings.HasPrefix(text, "https://") {
			_ = b.sendMessage(ctx, chatID, "❌ Ссылка должна начинаться с https://. Попробуй ещё раз:", false, nil)
			return
		}
		b.storage.SetMiniAppURL(text)
		b.storage.SetState(uid, "")
		b.SyncMenuButton(ctx)
		akb := adminKeyboard()
		_ = b.sendMessage(ctx, chatID, "✅ Mini App подключён: <code>"+escapeHTML(text)+"</code>", true, &akb)

	case "wait_broadcast":
		if text == "" {
			_ = b.sendMessage(ctx, chatID, "Сообщение не может быть пустым. Отправь текст:", false, nil)
			return
		}
		b.storage.SetState(uid, "")
		ids := b.storage.GetAllUserIDs()
		sent, failed := 0, 0
		for _, targetID := range ids {
			if err := b.sendMessage(ctx, targetID, msg.Text, false, nil); err != nil {
				failed++
			} else {
				sent++
			}
			time.Sleep(35 * time.Millisecond)
		}
		akb := adminKeyboard()
		_ = b.sendMessage(ctx, chatID, fmt.Sprintf("📢 Рассылка завершена.\n✅ Отправлено: %d\n❌ Ошибок: %d", sent, failed), false, &akb)
	}
}

func (b *TelegramBot) renderAdminSummary() string {
	total, reached := b.storage.GetStats()
	conv := 0.0
	if total > 0 {
		conv = float64(reached) * 100.0 / float64(total)
	}
	refCode := b.storage.GetRefCode()
	miniURL := b.storage.GetMiniAppURL()
	if miniURL == "" {
		miniURL = "не задан"
	}
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	memMB := float64(ms.Alloc) / (1024 * 1024)
	uptime := time.Since(b.startedAt).Round(time.Second)

	return fmt.Sprintf(
		"⚙️ <b>Админ-панель (Go Engine)</b>\n\n"+
			"🔑 Текущий реф-код: <code>%s</code>\n"+
			"🌐 Mini App URL: <code>%s</code>\n"+
			"👥 Всего пользователей: <b>%d</b>\n"+
			"🎁 Дошли до кода: <b>%d</b> (<b>%.1f%%</b>)\n"+
			"⚡ Режим: <b>%s</b> | ОЗУ: <b>%.1f МБ</b> | Аптайм: <b>%s</b>",
		escapeHTML(refCode),
		escapeHTML(miniURL),
		total,
		reached,
		conv,
		strings.ToUpper(b.mode),
		memMB,
		uptime.String(),
	)
}

func (b *TelegramBot) renderDetailedStats() string {
	total, reached := b.storage.GetStats()
	conv := 0.0
	if total > 0 {
		conv = float64(reached) * 100.0 / float64(total)
	}
	recent := b.storage.GetRecentUsers(8)
	var sb strings.Builder
	sb.WriteString("📊 <b>Подробная статистика</b>\n\n")
	sb.WriteString(fmt.Sprintf("• Всего запустили бота: <b>%d</b>\n", total))
	sb.WriteString(fmt.Sprintf("• Дошли до реф-кода: <b>%d</b> (<b>%.1f%%</b>)\n", reached, conv))
	sb.WriteString(fmt.Sprintf("• Текущий код: <code>%s</code>\n\n", escapeHTML(b.storage.GetRefCode())))

	if len(recent) == 0 {
		sb.WriteString("<i>Пользователей пока нет.</i>")
	} else {
		sb.WriteString("<b>Последние зашедшие (до 8):</b>\n")
		for _, u := range recent {
			mark := "⏳"
			if u.ReachedRef {
				mark = "✅"
			}
			handle := strconv.FormatInt(u.ID, 10)
			if u.Username != "" {
				handle = "@" + escapeHTML(u.Username)
			} else if u.FullName != "" {
				handle = escapeHTML(u.FullName)
			}
			sb.WriteString(fmt.Sprintf("%s %s (<code>%d</code>)\n", mark, handle, u.ID))
		}
	}
	return sb.String()
}

func (b *TelegramBot) handleCallback(ctx context.Context, cb *TGCallbackQuery) {
	if cb.From == nil || cb.Message == nil {
		return
	}
	uid := cb.From.ID
	chatID := cb.Message.Chat.ID
	msgID := cb.Message.MessageID

	switch cb.Data {
	case "step_intro":
		b.storage.SetState(uid, "")
		kb := b.startKeyboard(b.isAdmin(uid))
		_ = b.editMessage(ctx, chatID, msgID, introText, true, &kb)
		b.answerCallback(ctx, cb.ID, "", false)

	case "step_apps":
		kb := b.appsKeyboard()
		_ = b.editMessage(ctx, chatID, msgID, appsText, true, &kb)
		b.answerCallback(ctx, cb.ID, "", false)

	case "step_guide":
		kb := b.guideKeyboard()
		_ = b.editMessage(ctx, chatID, msgID, guideText, true, &kb)
		b.answerCallback(ctx, cb.ID, "", false)

	case "step_ref":
		b.storage.MarkReachedRef(uid)
		code := b.storage.GetRefCode()
		refText := "🎁 <b>Твой реферальный код:</b>\n\n" +
			"<code>" + escapeHTML(code) + "</code>\n" +
			"<i>(нажми на код, чтобы скопировать)</i>\n\n" +
			"💡 <b>Зачем вводить именно этот код?</b>\n" +
			"• Я поделюсь с тобой <b>частью денег с рефералки</b>.\n" +
			"• Дам личные <b>советы, как быстро брать заказы и больше зарабатывать</b>.\n\n" +
			"Введи код при регистрации или в разделе промокодов в приложении!"
		kb := b.refKeyboard()
		_ = b.editMessage(ctx, chatID, msgID, refText, true, &kb)
		b.answerCallback(ctx, cb.ID, "", false)

	case "admin_menu":
		if !b.isAdmin(uid) {
			b.answerCallback(ctx, cb.ID, "⛔ Доступ запрещён", true)
			return
		}
		b.storage.SetState(uid, "")
		akb := adminKeyboard()
		_ = b.editMessage(ctx, chatID, msgID, b.renderAdminSummary(), true, &akb)
		b.answerCallback(ctx, cb.ID, "", false)

	case "admin_stats":
		if !b.isAdmin(uid) {
			b.answerCallback(ctx, cb.ID, "⛔ Доступ запрещён", true)
			return
		}
		ckb := InlineMarkup{
			InlineKeyboard: [][]InlineButton{
				{{Text: "🔄 Обновить", CallbackData: "admin_stats"}},
				{{Text: "⬅️ Назад в админку", CallbackData: "admin_menu"}},
			},
		}
		_ = b.editMessage(ctx, chatID, msgID, b.renderDetailedStats(), true, &ckb)
		b.answerCallback(ctx, cb.ID, "", false)

	case "admin_set_ref":
		if !b.isAdmin(uid) {
			b.answerCallback(ctx, cb.ID, "⛔ Доступ запрещён", true)
			return
		}
		b.storage.SetState(uid, "wait_ref_code")
		ckb := adminCancelKeyboard()
		_ = b.editMessage(ctx, chatID, msgID, "🔑 Отправь новый реферальный код одним сообщением:", false, &ckb)
		b.answerCallback(ctx, cb.ID, "", false)

	case "admin_set_webapp":
		if !b.isAdmin(uid) {
			b.answerCallback(ctx, cb.ID, "⛔ Доступ запрещён", true)
			return
		}
		b.storage.SetState(uid, "wait_mini_app_url")
		ckb := adminCancelKeyboard()
		_ = b.editMessage(ctx, chatID, msgID, "🌐 Отправь HTTPS-ссылку на Mini App (например, <code>https://ваш-домен.bothost.ru/</code>) или <code>off</code> для отключения:", true, &ckb)
		b.answerCallback(ctx, cb.ID, "", false)

	case "admin_broadcast":
		if !b.isAdmin(uid) {
			b.answerCallback(ctx, cb.ID, "⛔ Доступ запрещён", true)
			return
		}
		b.storage.SetState(uid, "wait_broadcast")
		ckb := adminCancelKeyboard()
		_ = b.editMessage(ctx, chatID, msgID, "📢 Отправь текст сообщения для рассылки всем пользователям:", false, &ckb)
		b.answerCallback(ctx, cb.ID, "", false)

	default:
		b.answerCallback(ctx, cb.ID, "", false)
	}
}

// ============================================================================
// Embedded Pre-Gzipped RAM Web Server (Telegram Mini App + Webhook)
// ============================================================================

//go:embed web/index.html web/styles.css web/app.js
var webAssets embed.FS

type cachedAsset struct {
	raw         []byte
	gz          []byte
	etag        string
	contentType string
}

type WebServer struct {
	cfg       Config
	storage   *Storage
	bot       *TelegramBot
	startedAt time.Time

	mu      sync.RWMutex
	htmlDoc cachedAsset
	cssDoc  cachedAsset
	jsDoc   cachedAsset
}

func compressGzip(data []byte) []byte {
	var buf bytes.Buffer
	gw, err := gzip.NewWriterLevel(&buf, gzip.BestCompression)
	if err != nil {
		return nil
	}
	_, _ = gw.Write(data)
	_ = gw.Close()
	return buf.Bytes()
}

func makeAsset(raw []byte, contentType string) cachedAsset {
	sum := sha256.Sum256(raw)
	return cachedAsset{
		raw:         raw,
		gz:          compressGzip(raw),
		etag:        `"` + hex.EncodeToString(sum[:8]) + `"`,
		contentType: contentType,
	}
}

func NewWebServer(cfg Config, storage *Storage, bot *TelegramBot) (*WebServer, error) {
	cssRaw, err := webAssets.ReadFile("web/styles.css")
	if err != nil {
		return nil, err
	}
	jsRaw, err := webAssets.ReadFile("web/app.js")
	if err != nil {
		return nil, err
	}

	ws := &WebServer{
		cfg:       cfg,
		storage:   storage,
		bot:       bot,
		startedAt: time.Now(),
		cssDoc:    makeAsset(cssRaw, "text/css; charset=utf-8"),
		jsDoc:     makeAsset(jsRaw, "application/javascript; charset=utf-8"),
	}
	if err := ws.RebuildHTML(); err != nil {
		return nil, err
	}
	return ws, nil
}

func (ws *WebServer) RebuildHTML() error {
	htmlRaw, err := webAssets.ReadFile("web/index.html")
	if err != nil {
		return err
	}
	refJSON, _ := json.Marshal(ws.storage.GetRefCode())

	htmlStr := string(htmlRaw)
	htmlStr = strings.Replace(htmlStr, `<link rel="stylesheet" href="./styles.css" />`, "<style>\n"+string(ws.cssDoc.raw)+"\n</style>", 1)
	initSnippet := "<script>window.__INIT_REF_CODE__=" + string(refJSON) + ";</script>\n<script>\n" + string(ws.jsDoc.raw) + "\n</script>"
	htmlStr = strings.Replace(htmlStr, `<script src="./app.js"></script>`, initSnippet, 1)

	asset := makeAsset([]byte(htmlStr), "text/html; charset=utf-8")

	ws.mu.Lock()
	ws.htmlDoc = asset
	ws.mu.Unlock()
	return nil
}

func serveAsset(w http.ResponseWriter, r *http.Request, asset cachedAsset, cacheControl string) {
	w.Header().Set("Content-Type", asset.contentType)
	w.Header().Set("ETag", asset.etag)
	w.Header().Set("Cache-Control", cacheControl)
	w.Header().Set("Vary", "Accept-Encoding")
	w.Header().Set("X-Content-Type-Options", "nosniff")

	if inm := r.Header.Get("If-None-Match"); inm != "" && inm == asset.etag {
		w.WriteHeader(http.StatusNotModified)
		return
	}

	if len(asset.gz) > 0 && strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
		w.Header().Set("Content-Encoding", "gzip")
		w.WriteHeader(http.StatusOK)
		if r.Method != http.MethodHead {
			_, _ = w.Write(asset.gz)
		}
		return
	}

	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(asset.raw)
	}
}

func (ws *WebServer) Handler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" && r.URL.Path != "/index.html" {
			http.NotFound(w, r)
			return
		}
		ws.mu.RLock()
		doc := ws.htmlDoc
		ws.mu.RUnlock()
		serveAsset(w, r, doc, "no-cache, must-revalidate")
	})

	mux.HandleFunc("/styles.css", func(w http.ResponseWriter, r *http.Request) {
		serveAsset(w, r, ws.cssDoc, "public, max-age=31536000, immutable")
	})

	mux.HandleFunc("/app.js", func(w http.ResponseWriter, r *http.Request) {
		serveAsset(w, r, ws.jsDoc, "public, max-age=31536000, immutable")
	})

	mux.HandleFunc("/api/config", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(map[string]string{
			"ref_code": ws.storage.GetRefCode(),
			"mentor":   "Feexees",
		})
	})

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		total, reached := ws.storage.GetStats()
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":      "ok",
			"engine":      "go",
			"uptime_sec":  int(time.Since(ws.startedAt).Seconds()),
			"users":       total,
			"reached_ref": reached,
		})
	})

	mux.HandleFunc("/tg/webhook", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if ws.cfg.WebhookSecret != "" && r.Header.Get("X-Telegram-Bot-Api-Secret-Token") != ws.cfg.WebhookSecret {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var upd TGUpdate
		if err := json.Unmarshal(body, &upd); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusOK)
		go ws.bot.HandleUpdate(r.Context(), upd)
	})

	return mux
}

// ============================================================================
// Entrypoint
// ============================================================================

func main() {
	cfg, err := LoadConfig()
	if err != nil {
		log.Fatalf("Config error: %v", err)
	}

	var webSrv *WebServer
	storage := NewStorage(cfg.DataPath, cfg.DefaultRefCode, cfg.MiniAppURL, func() {
		if webSrv != nil {
			_ = webSrv.RebuildHTML()
		}
	})
	defer storage.Close()

	bot := NewTelegramBot(cfg, storage)
	webSrv, err = NewWebServer(cfg, storage, bot)
	if err != nil {
		log.Fatalf("WebServer init error: %v", err)
	}

	addr := "0.0.0.0:" + cfg.Port
	httpSrv := &http.Server{
		Addr:              addr,
		Handler:           webSrv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Printf("Mini App & Webhook HTTP server listening on http://%s", addr)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("HTTP server error: %v", err)
		}
	}()

	bot.SyncMenuButton(ctx)
	mode := bot.SetupMode(ctx)
	if mode == "polling" {
		go bot.RunPolling(ctx)
	}

	<-ctx.Done()
	log.Println("Shutting down gracefully...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutdownCtx)
}
