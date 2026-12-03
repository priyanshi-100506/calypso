package main

import (
	"fmt"
	"sync"
	"time"
)

func main() {
	var mu sync.RWMutex
	value := 0

	var wg sync.WaitGroup

	// Three readers
	for i := 1; i <= 3; i++ {
		wg.Add(1)

		go func(id int) {
			defer wg.Done()

			mu.RLock()
			fmt.Println("Reader", id, "read:", value)
			time.Sleep(500 * time.Millisecond)
			mu.RUnlock()
		}(i)
	}

	// One writer
	wg.Add(1)

	go func() {
		defer wg.Done()

		time.Sleep(100 * time.Millisecond)

		mu.Lock()
		value++
		fmt.Println("Writer changed value to:", value)
		mu.Unlock()
	}()

	wg.Wait()
}