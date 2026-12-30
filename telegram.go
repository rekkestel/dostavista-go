package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"time"
)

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
	url := b.storage.BuildMiniAppURL()
	var payload map[string]any
	if url != "" {
		payload = map[string]any{
			"menu_button": map[string]any{
				"type":     "web_app",
				"text":     "Гайд 14+ и код",
				"web_app":  map[string]string{"url": url},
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
			{{Text: "📊 Статистика", CallbackData: "admin_stats"}},
			{{Text: "📢 Рассылка", CallbackData: "admin_broadcast"}},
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
		_ = b.sendMessage(ctx, chatID, "✅ Реферальный код обновлён на: <code>"+escapeHTML(text)+"</code>", true, &akb)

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
			time.Sleep(35 * time.Millisecond) // Respect Telegram ~30 msg/s broadcast limit
		}
		akb := adminKeyboard()
		_ = b.sendMessage(ctx, chatID, fmt.Sprintf("📢 Рассылка завершена.\n✅ Отправлено: %d\n❌ Ошибок: %d", sent, failed), false, &akb)
	}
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
		total, reached := b.storage.GetStats()
		refCode := b.storage.GetRefCode()
		miniURL := b.storage.GetMiniAppURL()
		if miniURL == "" {
			miniURL = "не задан"
		}
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		memMB := float64(ms.Alloc) / (1024 * 1024)
		uptime := time.Since(b.startedAt).Round(time.Second)

		text := fmt.Sprintf(
			"⚙️ <b>Админ-панель (Go Engine)</b>\n\n"+
				"🔑 Текущий реф-код: <code>%s</code>\n"+
				"🌐 Mini App URL: <code>%s</code>\n"+
				"👥 Всего пользователей: <b>%d</b>\n"+
				"🎁 Дошли до кода: <b>%d</b>\n"+
				"⚡ Режим: <b>%s</b> | ОЗУ: <b>%.1f МБ</b> | Аптайм: <b>%s</b>",
			escapeHTML(refCode),
			escapeHTML(miniURL),
			total,
			reached,
			strings.ToUpper(b.mode),
			memMB,
			uptime.String(),
		)
		akb := adminKeyboard()
		_ = b.editMessage(ctx, chatID, msgID, text, true, &akb)
		b.answerCallback(ctx, cb.ID, "", false)

	case "admin_stats":
		if !b.isAdmin(uid) {
			b.answerCallback(ctx, cb.ID, "⛔ Доступ запрещён", true)
			return
		}
		total, reached := b.storage.GetStats()
		b.answerCallback(ctx, cb.ID, "Всего пользователей: "+strconv.Itoa(total)+"\nДошли до реф-кода: "+strconv.Itoa(reached), true)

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
