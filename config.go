package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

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
		val := strings.TrimSpace(v)
		val = strings.Trim(val, `"'`)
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
