package main

import (
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

type UserRecord struct {
	Username   string `json:"username,omitempty"`
	FullName   string `json:"full_name"`
	ReachedRef bool   `json:"reached_ref"`
}

type PersistedData struct {
	RefCode    string                 `json:"ref_code"`
	MiniAppURL string                 `json:"mini_app_url"`
	Users      map[int64]*UserRecord  `json:"users"`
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
