//go:build windows

package main

import (
	"syscall"
	"time"
)

var (
	user32               = syscall.NewLazyDLL("user32.dll")
	procGetAsyncKeyState = user32.NewProc("GetAsyncKeyState")
)

const vkLButton = 0x01 // левая кнопка мыши

func lbuttonDown() bool {
	r, _, _ := procGetAsyncKeyState.Call(uintptr(vkLButton))
	return r&0x8000 != 0
}

// WatchClicks опрашивает состояние левой кнопки и шлёт время нажатия
// на каждый переход "отпущена -> нажата". Без хуков и без прав админа.
func WatchClicks(out chan<- time.Time) {
	prev := false
	t := time.NewTicker(5 * time.Millisecond)
	defer t.Stop()
	for range t.C {
		now := lbuttonDown()
		if now && !prev {
			select {
			case out <- time.Now():
			default:
			}
		}
		prev = now
	}
}
