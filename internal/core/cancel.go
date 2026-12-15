package core

import (
	"context"
	"sync"
)

// CancelledMessage é o erro devolvido quando a API pediu para cortar a
// operação. A API troca pelo "Cancelada por <nome>".
const CancelledMessage = "cancelada"

// Teto de pedidos de cancelamento lembrados sem operação conhecida.
const maxPendingCancels = 1000

// cancelRegistry guarda o CancelFunc de cada operação em execução e os
// pedidos que chegaram antes de ela começar. Tem trava própria: o canal
// rápido cancela sem esperar o ledger.
type cancelRegistry struct {
	mu       sync.Mutex
	running  map[string]context.CancelFunc
	inflight map[string]struct{}
	asked    map[string]struct{}
}

func newCancelRegistry() *cancelRegistry {
	return &cancelRegistry{
		running:  map[string]context.CancelFunc{},
		inflight: map[string]struct{}{},
		asked:    map[string]struct{}{},
	}
}

// claim marca a operação como em andamento. False se já está rodando.
func (c *cancelRegistry) claim(id string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, busy := c.inflight[id]; busy {
		return false
	}
	c.inflight[id] = struct{}{}
	return true
}

// run devolve o contexto da execução e a função que a encerra, que diz se
// houve pedido de cancelamento.
func (c *cancelRegistry) run(id string) (context.Context, func() bool) {
	ctx, cancel := context.WithCancel(context.Background())
	c.mu.Lock()
	c.running[id] = cancel
	if _, asked := c.asked[id]; asked {
		cancel()
	}
	c.mu.Unlock()
	return ctx, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		cancel()
		_, asked := c.asked[id]
		delete(c.running, id)
		delete(c.asked, id)
		delete(c.inflight, id)
		return asked
	}
}

// release solta uma operação reservada que não chegou a rodar.
func (c *cancelRegistry) release(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.inflight, id)
	delete(c.asked, id)
}

// cancel corta as operações em execução e lembra as que ainda vão começar.
// ID desconhecido (já terminada) só ocupa a lista até o teto.
func (c *cancelRegistry) cancel(ids []string) {
	if len(ids) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.asked)+len(ids) > maxPendingCancels {
		for id := range c.asked {
			if _, busy := c.inflight[id]; !busy {
				delete(c.asked, id)
			}
		}
	}
	for _, id := range ids {
		c.asked[id] = struct{}{}
		if cancel, ok := c.running[id]; ok {
			cancel()
		}
	}
}
