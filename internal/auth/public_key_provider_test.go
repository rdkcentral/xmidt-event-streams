// SPDX-FileCopyrightText: 2017 Comcast Cable Communications Management, LLC
// SPDX-License-Identifier: Apache-2.0

package auth

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/fogfish/opts"
	"github.com/lestrrat-go/jwx/v4/jwa"
	"github.com/lestrrat-go/jwx/v4/jwk"
	"github.com/lestrrat-go/jwx/v4/jwt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func TestExpandKeySetByAlgorithm(t *testing.T) {
	raw, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	key1, err := jwk.Import[jwk.Key](raw)
	require.NoError(t, err)
	require.NoError(t, key1.Set("kid", "123"))

	key2, err := jwk.Import[jwk.Key](raw)
	require.NoError(t, err)
	require.NoError(t, key2.Set("kid", "124"))
	require.NoError(t, key2.Set("alg", jwa.RS256()))

	keySet := jwk.NewSet()
	require.NoError(t, keySet.AddKey(key1))
	require.NoError(t, keySet.AddKey(key2))

	keySetWithAlg, err := ExpandKeySetByAlgorithm(keySet)
	require.NoError(t, err)

	// key1 becomes RS256, RS384 and RS512; key2 is kept as it is.
	assert.Equal(t, 4, keySetWithAlg.Len())
	for _, key := range keySetWithAlg.All() {
		alg, ok := key.Algorithm()
		assert.True(t, ok)
		assert.NotEmpty(t, alg.String())
	}
}

// signingKey is an RSA key published without an alg field, the way the
// production key endpoint publishes its keys.
type signingKey struct {
	private jwk.Key
	public  jwk.Key
}

func newSigningKey(t *testing.T, kid string) signingKey {
	t.Helper()

	raw, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	private, err := jwk.Import[jwk.Key](raw)
	require.NoError(t, err)
	require.NoError(t, private.Set(jwk.KeyIDKey, kid))

	public, err := jwk.PublicKeyOf(private)
	require.NoError(t, err)
	_, hasAlg := public.Algorithm()
	require.False(t, hasAlg)

	return signingKey{private: private, public: public}
}

func (k signingKey) token(t *testing.T) string {
	t.Helper()

	tok, err := jwt.NewBuilder().
		Subject("test-subject").
		IssuedAt(time.Now().Add(-time.Minute)).
		Expiration(time.Now().Add(time.Hour)).
		Claim("capabilities", []string{"x1:webpa:api:.*:all"}).
		Build()
	require.NoError(t, err)

	signed, err := jwt.Sign(tok, jwt.WithKey(jwa.RS256(), k.private))
	require.NoError(t, err)

	return string(signed)
}

// keyServer serves a JWKS that a test can swap or break while it runs.
type keyServer struct {
	*httptest.Server

	mu     sync.Mutex
	keys   []jwk.Key
	broken bool
}

func newKeyServer(t *testing.T, keys ...jwk.Key) *keyServer {
	t.Helper()

	ks := &keyServer{keys: keys}
	ks.Server = httptest.NewServer(http.HandlerFunc(ks.serve))
	t.Cleanup(ks.Close)

	return ks
}

func (ks *keyServer) serve(w http.ResponseWriter, _ *http.Request) {
	ks.mu.Lock()
	defer ks.mu.Unlock()

	if ks.broken {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}

	set := jwk.NewSet()
	for _, k := range ks.keys {
		_ = set.AddKey(k)
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(set)
}

func (ks *keyServer) set(broken bool, keys ...jwk.Key) {
	ks.mu.Lock()
	defer ks.mu.Unlock()

	ks.broken = broken
	ks.keys = keys
}

func newJwtAuth(t *testing.T, provider PublicKeyProvider) *Auth {
	t.Helper()

	a, err := New([]opts.Option[Auth]{
		IsBasic(false),
		WithPublicKeyProvider(provider),
		WithLogger(zap.NewNop()),
	})
	require.NoError(t, err)
	require.NotNil(t, a.Middleware)

	return a
}

func status(a *Auth, token string) int {
	h := a.Middleware.ThenFunc(func(http.ResponseWriter, *http.Request) {})

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/", nil)
	req.Header.Set("Authorization", fmt.Sprintf("Bearer %s", token))
	res := httptest.NewRecorder()
	h.ServeHTTP(res, req)

	return res.Code
}

func eventuallyStatus(t *testing.T, a *Auth, token string, want int) {
	t.Helper()

	assert.Eventually(t, func() bool { return status(a, token) == want },
		10*time.Second, 100*time.Millisecond, "expected status %d", want)
}

// Keys without alg, fetched over HTTP, verify an RS256 token end to end.
func TestGetKeysWithoutAlg(t *testing.T) {
	key := newSigningKey(t, "k1")
	srv := newKeyServer(t, key.public)

	provider := NewKeyProvider(1, srv.URL)

	set, err := provider.GetKeys(t.Context())
	require.NoError(t, err)
	assert.Equal(t, len(AlgMap["RSA"]), set.Len())

	a := newJwtAuth(t, provider)
	assert.Equal(t, http.StatusOK, status(a, key.token(t)))

	other := newSigningKey(t, "k1")
	assert.NotEqual(t, http.StatusOK, status(a, other.token(t)))
}

// The service still starts when the key endpoint is down, rejects tokens
// until it comes back, and then accepts them without a restart.
func TestGetKeysNotReadyAtStartup(t *testing.T) {
	key := newSigningKey(t, "k1")
	srv := newKeyServer(t)
	srv.set(true)

	provider := &PublicKey{
		keyUrl:          srv.URL,
		readyTimeout:    200 * time.Millisecond,
		refreshInterval: time.Second,
	}

	set, err := provider.GetKeys(t.Context())
	require.ErrorIs(t, err, ErrKeysNotReady)
	require.NotNil(t, set)

	a := newJwtAuth(t, provider)
	assert.NotEqual(t, http.StatusOK, status(a, key.token(t)))

	srv.set(false, key.public)
	eventuallyStatus(t, a, key.token(t), http.StatusOK)
}

// A key rotation at the endpoint is picked up by the background refresh:
// tokens from the new key start working and tokens from the old key stop.
func TestKeyRotation(t *testing.T) {
	oldKey := newSigningKey(t, "old")
	newKey := newSigningKey(t, "new")
	srv := newKeyServer(t, oldKey.public)

	provider := &PublicKey{
		keyUrl:          srv.URL,
		readyTimeout:    5 * time.Second,
		refreshInterval: time.Second,
	}

	a := newJwtAuth(t, provider)
	assert.Equal(t, http.StatusOK, status(a, oldKey.token(t)))
	assert.NotEqual(t, http.StatusOK, status(a, newKey.token(t)))

	srv.set(false, newKey.public)
	eventuallyStatus(t, a, newKey.token(t), http.StatusOK)
	assert.NotEqual(t, http.StatusOK, status(a, oldKey.token(t)))

	// A failed refresh keeps the last good keys.
	srv.set(true)
	time.Sleep(2 * time.Second)
	assert.Equal(t, http.StatusOK, status(a, newKey.token(t)))
}

// A bad key URL is a configuration error, and New reports it instead of
// returning an Auth with no middleware.
func TestNewFailsOnBadKeyURL(t *testing.T) {
	_, err := New([]opts.Option[Auth]{
		IsBasic(false),
		WithPublicKeyProvider(NewKeyProvider(1, "://not a url")),
		WithLogger(zap.NewNop()),
	})
	assert.Error(t, err)
}
