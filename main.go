package main

import (
	"container/list"
	"net/http"
	"os"
	"sync"
	"time"
)

type waiter struct {
	ch chan string
}

type queue struct {
	messages []string
	waiters  *list.List
}

type broker struct {
	mu     sync.Mutex
	queues map[string]*queue
}

func newBroker() *broker {
	return &broker{queues: make(map[string]*queue)}
}

func (b *broker) get(name string) *queue {
	q, ok := b.queues[name]
	if !ok {
		q = &queue{waiters: list.New()}
		b.queues[name] = q
	}

	return q
}

func (b *broker) put(name, msg string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	q := b.get(name)

	if e := q.waiters.Front(); e != nil {
		q.waiters.Remove(e)
		e.Value.(*waiter).ch <- msg

		return
	}

	q.messages = append(q.messages, msg)
}

func (b *broker) take(name string) (string, bool, *waiter, *queue) {
	b.mu.Lock()
	defer b.mu.Unlock()
	q := b.get(name)

	if len(q.messages) > 0 {
		msg := q.messages[0]
		q.messages = q.messages[1:]

		return msg, true, nil, nil
	}

	w := &waiter{ch: make(chan string, 1)}
	q.waiters.PushBack(w)

	return "", false, w, q
}

func (b *broker) cancel(q *queue, w *waiter) {
	b.mu.Lock()
	defer b.mu.Unlock()

	for e := q.waiters.Front(); e != nil; e = e.Next() {
		if e.Value.(*waiter) == w {
			q.waiters.Remove(e)

			return
		}
	}
}

func (b *broker) handler(w http.ResponseWriter, r *http.Request) {
	name := r.URL.Path[1:]
	if name == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	switch r.Method {
	case http.MethodPut:
		v := r.URL.Query().Get("v")
		if v == "" {
			w.WriteHeader(http.StatusBadRequest)

			return
		}
		b.put(name, v)
	case http.MethodGet:
		if msg, ok, waiter, q := b.take(name); ok {
			w.Write([]byte(msg))
		} else {
			d, _ := time.ParseDuration(r.URL.Query().Get("timeout") + "s")
			if d <= 0 {
				b.cancel(q, waiter)
				w.WriteHeader(http.StatusNotFound)

				return
			}
			select {
			case msg := <-waiter.ch:
				w.Write([]byte(msg))
			case <-time.After(d):
				b.cancel(q, waiter)
				select {
				case msg := <-waiter.ch:
					w.Write([]byte(msg))
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}
		}
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func main() {
	if len(os.Args) < 2 {
		os.Exit(1)
	}

	b := newBroker()
	http.HandleFunc("/", b.handler)
	http.ListenAndServe(":"+os.Args[1], nil)
}
