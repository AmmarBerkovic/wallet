// Package provider is the boundary where our database stops and someone else's
// money starts. The provider gives three answers, not two: yes, no, and I don't
// know — and the third is the one the rest of the system is built around.
package provider

import (
	"context"
	"errors"
	"sync"
)

var (
	// ErrRefused is a definite no. The provider has the request and declined
	// it; no money moved, and the hold can be released.
	ErrRefused = errors.New("provider: payment refused")

	// ErrUnknown is a timeout, a 500, a dropped connection — anything that
	// leaves us unable to say whether the money moved. It is not a failure.
	// Treating it as one is how a system pays twice or loses a payment.
	ErrUnknown = errors.New("provider: outcome unknown")
)

// Payment is one instruction to move money. Key is our idempotency key, stored
// on the withdrawal before the first call and reused by every retry.
type Payment struct {
	Key       string
	Reference string
	Amount    int64
}

// Receipt is the provider's acknowledgement.
type Receipt struct {
	ProviderRef string
}

// Client is the provider as this system needs it.
type Client interface {
	Pay(ctx context.Context, p Payment) (Receipt, error)
}

// Behaviour is what the fake does when asked to pay.
type Behaviour int

const (
	Succeeds Behaviour = iota
	// Refuses declines outright: a definite no, no money moved.
	Refuses
	// TimesOut answers nothing at all, and no money moved. Indistinguishable
	// from the case below, which is the entire problem.
	TimesOut
	// TakesTheMoneyThenFails moves the money and then fails to say so. This is
	// the case that cannot be tested against a real sandbox on demand, and the
	// reason the fake exists at all.
	TakesTheMoneyThenFails
)

// Fake is a provider under our control. It is idempotent on Key, as the real
// one is contracted to be: the same key twice moves money once and returns the
// original receipt.
type Fake struct {
	Behaviour Behaviour

	mu    sync.Mutex
	moved map[string]Receipt // by idempotency key
	calls int
}

func NewFake(b Behaviour) *Fake {
	return &Fake{Behaviour: b, moved: map[string]Receipt{}}
}

func (f *Fake) Pay(ctx context.Context, p Payment) (Receipt, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++

	// The retry of a payment already made. The provider recognises the key and
	// does not move the money a second time.
	if receipt, ok := f.moved[p.Key]; ok {
		return receipt, nil
	}

	switch f.Behaviour {
	case Refuses:
		return Receipt{}, ErrRefused
	case TimesOut:
		return Receipt{}, ErrUnknown
	case TakesTheMoneyThenFails:
		f.moved[p.Key] = Receipt{ProviderRef: "pr_" + p.Key}
		return Receipt{}, ErrUnknown
	default:
		receipt := Receipt{ProviderRef: "pr_" + p.Key}
		f.moved[p.Key] = receipt
		return receipt, nil
	}
}

// Moved reports how many distinct payments the provider actually made. The
// assertion that matters in every test here.
func (f *Fake) Moved() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.moved)
}

// Calls reports how many times it was asked, made or not.
func (f *Fake) Calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}
