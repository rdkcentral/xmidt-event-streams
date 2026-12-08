// SPDX-FileCopyrightText: 2017 Comcast Cable Communications Management, LLC
// SPDX-License-Identifier: Apache-2.0

package auth

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/jwx-go/jwkfetch/v4"
	"github.com/lestrrat-go/httprc/v3"
	"github.com/lestrrat-go/jwx/v4/jwa"
	"github.com/lestrrat-go/jwx/v4/jwk"
)

// AlgMap lists the signature algorithms assigned to a key that has no
// alg field, by key type.
var AlgMap = map[string][]jwa.SignatureAlgorithm{
	"RSA": {jwa.RS256(), jwa.RS384(), jwa.RS512()},
	"EC":  {jwa.ES256(), jwa.ES384(), jwa.ES512()},
}

// maxKeySetBodySize caps how much of the key endpoint's response is read.
const maxKeySetBodySize = 1 << 20

// defaultReadyTimeout bounds how long GetKeys waits for the first fetch.
const defaultReadyTimeout = 30 * time.Second

// ErrKeysNotReady means the key URL is registered but the first fetch has
// not succeeded yet. The returned set is still usable: it fills in once a
// background fetch succeeds, and until then every token is rejected.
var ErrKeysNotReady = errors.New("public keys registered but not yet fetched")

type PublicKeyProvider interface {
	GetKeys(context.Context) (jwk.Set, error)
}

type PublicKey struct {
	refreshIntervalHours int
	keyUrl               string
	readyTimeout         time.Duration

	// refreshInterval, when set, overrides refreshIntervalHours (tests only).
	refreshInterval time.Duration
}

func NewKeyProvider(refreshIntervalHours int, keyUrl string) PublicKeyProvider {
	return &PublicKey{
		refreshIntervalHours: refreshIntervalHours,
		keyUrl:               keyUrl,
		readyTimeout:         defaultReadyTimeout,
	}
}

// GetKeys returns a key set that refreshes itself in the background for the
// lifetime of ctx. It waits up to readyTimeout for the first fetch. If that
// fetch has not succeeded by then, it returns the set together with
// ErrKeysNotReady.
func (p *PublicKey) GetKeys(ctx context.Context) (jwk.Set, error) {
	ctrl, err := httprc.NewClient().Start(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to start key refresher: %w", err)
	}

	interval := p.refreshInterval
	if interval == 0 {
		interval = time.Duration(p.refreshIntervalHours) * time.Hour
	}

	var resourceOptions []httprc.NewResourceOption
	if interval > 0 {
		resourceOptions = append(resourceOptions, httprc.WithConstantInterval(interval))
	}

	r, err := httprc.NewResource[jwk.Set](p.keyUrl, keySetTransformer{}, resourceOptions...)
	if err != nil {
		return nil, fmt.Errorf("failed to create key resource for %q: %w", p.keyUrl, err)
	}

	readyCtx, cancel := context.WithTimeout(ctx, p.readyTimeout)
	defer cancel()

	set := jwkfetch.NewCachedSet(r)
	if err := ctrl.Add(readyCtx, r); err != nil {
		if errors.Is(err, httprc.ErrNotReady()) {
			return set, fmt.Errorf("%w: %w", ErrKeysNotReady, err)
		}
		return nil, fmt.Errorf("failed to register key URL %q: %w", p.keyUrl, err)
	}

	return set, nil
}

// keySetTransformer parses the key endpoint's response and gives every key
// without an alg field one copy per algorithm in AlgMap.
type keySetTransformer struct{}

func (keySetTransformer) Transform(_ context.Context, res *http.Response) (jwk.Set, error) {
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("unexpected status fetching public keys: %s", res.Status)
	}

	buf, err := io.ReadAll(io.LimitReader(res.Body, maxKeySetBodySize+1))
	if err != nil {
		return nil, fmt.Errorf("failed to read public keys: %w", err)
	}
	if len(buf) > maxKeySetBodySize {
		return nil, fmt.Errorf("public key response is larger than %d bytes", maxKeySetBodySize)
	}

	keySet, err := jwk.Parse(buf)
	if err != nil {
		return nil, fmt.Errorf("failed to parse public keys: %w", err)
	}

	return ExpandKeySetByAlgorithm(keySet)
}

// ExpandKeySetByAlgorithm returns a copy of keySet in which every key that has
// no alg field is replaced by one copy per algorithm listed in AlgMap for its
// key type. Keys that already have an alg are kept as they are.
//
// Comcast public keys do not have an alg field, and jwx needs it to pick
// a verification algorithm.
func ExpandKeySetByAlgorithm(keySet jwk.Set) (jwk.Set, error) {
	newKeys := jwk.NewSet()
	for _, key := range keySet.All() {
		if alg, ok := key.Algorithm(); ok && alg.String() != "" {
			if err := newKeys.AddKey(key); err != nil {
				return nil, err
			}
			continue
		}

		for _, alg := range AlgMap[key.KeyType().String()] {
			keyDup, err := key.Clone()
			if err != nil {
				return nil, err
			}

			if err := keyDup.Set(jwk.AlgorithmKey, alg); err != nil {
				return nil, err
			}

			if err := newKeys.AddKey(keyDup); err != nil {
				return nil, err
			}
		}
	}
	return newKeys, nil
}
