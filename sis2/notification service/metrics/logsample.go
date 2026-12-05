package metrics

import (
	"log"
	"sync"
	"time"
)

// LogSampled пишет в лог не чаще раза в секунду на ключ: под нагрузкой ошибки идут тысячами,
// а для диагностики нужен их текст, а не поток.
var (
	sampleMu   sync.Mutex
	sampleLast = map[string]time.Time{}
	sampleSkip = map[string]int{}
)

func LogSampled(key, format string, args ...any) {
	sampleMu.Lock()
	now := time.Now()
	if now.Sub(sampleLast[key]) < time.Second {
		sampleSkip[key]++
		sampleMu.Unlock()
		return
	}
	skipped := sampleSkip[key]
	sampleLast[key], sampleSkip[key] = now, 0
	sampleMu.Unlock()
	log.Printf("[%s] (+%d similar) "+format, append([]any{key, skipped}, args...)...)
}
