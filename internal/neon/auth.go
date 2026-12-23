package neon

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
)

// Keys signs the tokens of one cluster. Its pageserver and safekeeper hold only the public part.
// Neon tokens have no expiry, and Ed25519 signatures are deterministic, so a token stays the
// same until the keys change.
type Keys struct{ private ed25519.PrivateKey }

// GenerateKeys returns the PEM files of a new key pair.
func GenerateKeys() (private, public []byte, err error) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	privDER, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		return nil, nil, err
	}
	pubDER, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		return nil, nil, err
	}
	return pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: privDER}), pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: pubDER}), nil
}

func ParseKeys(private []byte) (*Keys, error) {
	block, _ := pem.Decode(private)
	if block == nil {
		return nil, errors.New("no PEM block")
	}
	key, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, err
	}
	priv, ok := key.(ed25519.PrivateKey)
	if !ok {
		return nil, errors.New("not an Ed25519 key")
	}
	return &Keys{priv}, nil
}

func (k *Keys) token(claims map[string]string) string {
	// Marshalling a map of strings cannot fail and sorts its keys.
	payload, _ := json.Marshal(claims)
	b64 := base64.RawURLEncoding.EncodeToString
	signed := b64([]byte(`{"alg":"EdDSA","typ":"JWT"}`)) + "." + b64(payload)
	return signed + "." + b64(ed25519.Sign(k.private, []byte(signed)))
}

// PageserverToken permits management of the pageserver.
func (k *Keys) PageserverToken() string { return k.token(map[string]string{"scope": "pageserverapi"}) }

// SafekeeperToken permits management of the safekeeper and reading WAL of every tenant.
func (k *Keys) SafekeeperToken() string { return k.token(map[string]string{"scope": "safekeeperdata"}) }

// TenantToken permits reading and writing the data of one tenant.
func (k *Keys) TenantToken(tenant string) string {
	return k.token(map[string]string{"scope": "tenant", "tenant_id": tenant})
}
