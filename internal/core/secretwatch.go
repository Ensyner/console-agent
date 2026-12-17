package core

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"time"

	"console/agent/internal/operations"
	"console/agent/internal/plane"
	"console/agent/internal/swarm"
)

// Arquivo com o que o Console entrega a cada service. Sem valor: modo,
// alvo, impressão e id do Docker secret. Serve para reanexar depois de um
// deploy de fora (ADR-008).
const deliveriesFileName = "secret-deliveries.json"

// Espera depois do evento, para juntar a rajada de um stack deploy.
var driftDebounce = 3 * time.Second

type deliveryStore struct {
	mu   sync.Mutex
	path string
	busy map[string]int
}

func newDeliveryStore(dataDir string) *deliveryStore {
	return &deliveryStore{path: filepath.Join(dataDir, deliveriesFileName), busy: map[string]int{}}
}

func (s *deliveryStore) load() map[string][]operations.Delivered {
	out := map[string][]operations.Delivered{}
	raw, err := os.ReadFile(s.path)
	if err == nil {
		_ = json.Unmarshal(raw, &out)
	}
	return out
}

func (s *deliveryStore) get(service string) []operations.Delivered {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.load()[service]
}

func (s *deliveryStore) set(service string, current []operations.Delivered) {
	s.mu.Lock()
	defer s.mu.Unlock()
	all := s.load()
	if len(current) == 0 {
		delete(all, service)
	} else {
		all[service] = current
	}
	raw, err := json.Marshal(all)
	if err != nil {
		return
	}
	tmp := s.path + ".tmp"
	if os.WriteFile(tmp, raw, 0o600) == nil {
		_ = os.Rename(tmp, s.path)
	}
}

// hold marca o service como em entrega: eventos dele são ignorados até o fim.
func (s *deliveryStore) hold(service string) func() {
	s.mu.Lock()
	s.busy[service]++
	s.mu.Unlock()
	return func() {
		s.mu.Lock()
		s.busy[service]--
		if s.busy[service] <= 0 {
			delete(s.busy, service)
		}
		s.mu.Unlock()
	}
}

func (s *deliveryStore) isBusy(service string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.busy[service] > 0
}

// rememberDeliveries guarda o estado depois de apply e detach.
func (r Runner) rememberDeliveries(name string, outcome operations.Outcome) {
	if r.state == nil || r.state.deliveries == nil {
		return
	}
	if name != operations.DockerSecretApply && name != operations.DockerSecretDetach {
		return
	}
	rollout, ok := outcome.Result.(operations.SecretRollout)
	if !ok || rollout.Service == "" {
		return
	}
	r.state.deliveries.set(rollout.Service, rollout.Current)
}

func secretServiceOf(name string, input map[string]any) string {
	if name != operations.DockerSecretApply && name != operations.DockerSecretDetach {
		return ""
	}
	service, _ := input["service"].(string)
	return service
}

// watcher é o Docker que avisa mudança em service.
type watcher interface {
	WatchServiceUpdates(ctx context.Context, onChange func(name string)) error
}

// watchSecrets vigia eventos de service e reanexa o que um deploy de fora
// apagou. Sem Swarm ou sem socket, tenta de novo a cada minuto.
func (r Runner) watchSecrets(ctx context.Context) {
	events, ok := r.engine.(watcher)
	engine, isSwarm := r.engine.(swarm.Engine)
	if !ok || !isSwarm || r.state == nil || r.state.deliveries == nil {
		return
	}
	go func() {
		pending := map[string]*time.Timer{}
		var mu sync.Mutex
		for ctx.Err() == nil {
			err := events.WatchServiceUpdates(ctx, func(service string) {
				if len(r.state.deliveries.get(service)) == 0 {
					return
				}
				mu.Lock()
				defer mu.Unlock()
				if timer, waiting := pending[service]; waiting {
					timer.Reset(driftDebounce)
					return
				}
				pending[service] = time.AfterFunc(driftDebounce, func() {
					mu.Lock()
					delete(pending, service)
					mu.Unlock()
					r.repair(ctx, engine, service)
				})
			})
			if err != nil && ctx.Err() == nil {
				r.logger.Printf("segredos: vigia de services parada: %v; tenta de novo em 1 min", err)
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Minute):
			}
		}
	}()
}

// repair compara o spec com o que o Console entregou. Arquivo some: monta
// de novo o mesmo Docker secret. Variável some: avisa a API, que entrega.
func (r Runner) repair(ctx context.Context, engine swarm.Engine, name string) {
	if r.state.deliveries.isBusy(name) {
		return
	}
	expected := r.state.deliveries.get(name)
	if len(expected) == 0 {
		return
	}
	service, err := engine.InspectService(ctx, name)
	if errors.Is(err, swarm.ErrNotFound) {
		r.state.deliveries.set(name, nil)
		return
	}
	if err != nil {
		return
	}
	drift := driftOf(service.Spec, expected)
	if len(drift.Reattached) == 0 && len(drift.Missing) == 0 {
		return
	}
	if len(drift.Reattached) > 0 {
		reattach(service.Spec, expected)
		if err := engine.UpdateService(ctx, service, false); err != nil {
			r.logger.Printf("segredos: não reanexou em %s: %v", name, err)
			drift.Missing = append(drift.Missing, drift.Reattached...)
			drift.Reattached = nil
		} else {
			r.logger.Printf("segredos: %d arquivo(s) reanexado(s) em %s", len(drift.Reattached), name)
		}
	}
	credential := r.credential()
	if credential == "" || r.plane == nil {
		return
	}
	drift.Service = name
	if err := r.plane.ReportSecretDrift(ctx, credential, drift); err != nil {
		r.logger.Printf("segredos: aviso de deploy de fora em %s não chegou à API", name)
	}
}

func driftOf(spec map[string]any, expected []operations.Delivered) plane.SecretDrift {
	drift := plane.SecretDrift{Reattached: []string{}, Missing: []string{}}
	files := swarm.FileSecrets(spec)
	envs := swarm.EnvNames(spec)
	managed := swarm.Managed(spec)
	for _, item := range expected {
		key := swarm.Key(item.Mode, item.Target)
		switch item.Mode {
		case swarm.ModeFile:
			lost := files[item.Target] != item.SecretID || (item.FileEnv != "" && !envs[item.FileEnv])
			if lost || managed[key] != item.Fingerprint {
				drift.Reattached = append(drift.Reattached, key)
			}
		case swarm.ModeEnv:
			if !envs[item.Target] || managed[key] != item.Fingerprint {
				drift.Missing = append(drift.Missing, key)
			}
		}
	}
	return drift
}

// reattach põe de volta os arquivos e o label dos que ainda valem.
func reattach(spec map[string]any, expected []operations.Delivered) {
	managed := swarm.Managed(spec)
	for _, item := range expected {
		if item.Mode != swarm.ModeFile || item.SecretID == "" {
			continue
		}
		swarm.PutFile(spec, item.Target, item.SecretID, item.DockerSecret, "", "", 0)
		if item.FileEnv != "" {
			swarm.PutEnv(spec, item.FileEnv, swarm.SecretsDir+item.Target)
			if base := swarm.BaseEnv(item.FileEnv); base != "" {
				swarm.DropEnv(spec, base)
			}
		}
		managed[swarm.Key(item.Mode, item.Target)] = item.Fingerprint
	}
	swarm.SetManaged(spec, managed)
}
