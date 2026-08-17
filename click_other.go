//go:build !windows

package main

import (
	"log"
	"time"
)

// WatchClicks — заглушка для Linux/macOS.
// Глобальный перехват мыши там требует X11/Quartz, самый простой путь —
// библиотека github.com/robotn/gohook (нужен CGO):
//
//	for ev := range hook.Start() {
//	    if ev.Kind == hook.MouseDown && ev.Button == 1 {
//	        out <- time.Now()
//	    }
//	}
func WatchClicks(out chan<- time.Time) {
	log.Println("ВНИМАНИЕ: захват кликов реализован только для Windows, см. click_other.go")
	select {}
}
