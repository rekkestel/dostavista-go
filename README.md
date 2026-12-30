# Dostavista Fast — Бот + Mini App на Go для Bothost.ru

Единый высокоскоростной сервис на **Go 1.23** (без внешних зависимостей): Telegram-бот и Telegram Mini App работают в одном процессе и в одном контейнере на **Bothost.ru**.

## Почему выбрали Go вместо Python и Rust
- **Быстрее Python:** нативный бинарник, вся статика (`index.html`, `styles.css`, `app.js`) вшита в память через `go:embed`, склеена в 1 HTTP-ответ и заранее сжата `gzip` (раздача за ~0.05 мс без обращений к диску).
- **Лучше подходит для Bothost.ru, чем Rust:** в Bothost **Go поддерживается нативно** (`go.mod` + `bothost.json`), собирается за 2–4 секунды и потребляет ~10–15 МБ ОЗУ (нет риска нехватки памяти при сборке, как у тяжёлых Rust-крейтов на младших тарифах).
- **Двойной режим бота (`auto`):** при наличии `PUBLIC_URL=https://...` работает через мгновенный **Webhook** (`POST /tg/webhook`), иначе — через быстрый **Long Polling** с постоянным HTTP/2 keep-alive пулом.
- **Динамический реф-код:** смена кода в админ-панели бота мгновенно обновляет и меню Telegram, и сам сайт Mini App в памяти без перезапуска.

## Запуск на Bothost.ru через GitHub
1. Залейте папку `dostavista_fast` в GitHub-репозиторий (`.env` уже в `.gitignore` — токен не попадёт в GitHub!).
2. В панели [Bothost.ru](https://bothost.ru/dashboard.php) создайте проект на базе **Go** (или **Dockerfile**) и подключите этот GitHub-репозиторий.
3. В переменных окружения контейнера укажите:
   - `BOT_TOKEN` = `<ваш_токен_от_BotFather>`
   - `ADMIN_IDS` = `<ваш_telegram_id>` *(через запятую, если админов несколько)*
   - `DEFAULT_REF_CODE` = `<ваш_реферальный_код>`
   - `PUBLIC_URL` = ваш HTTPS-домен, который выдал Bothost (например, `https://xxxx.bothost.ru`)
   - `DATA_PATH` = `/app/data/data.json` *(чтобы пользователи сохранялись между перезапусками)*
4. Для Mini App ничего дополнительно поднимать не нужно — сайт автоматически открывается по `https://xxxx.bothost.ru/`.

## Локальный запуск и тесты
```powershell
cd c:\Users\fort3\Downloads\dostavista_fast
go test -v ./...
go run .
```
