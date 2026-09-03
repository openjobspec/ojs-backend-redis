package server

import (
	commonconfig "github.com/openjobspec/ojs-go-backend-common/config"

	"github.com/openjobspec/ojs-backend-redis/internal/auth"
)

// Config holds server configuration from environment variables.
type Config struct {
	commonconfig.BaseConfig
	RedisURL          string
	RedisPoolSize     int
	RedisMinIdleConns int
}

// Authenticator applies the server-wide authentication precedence shared by
// HTTP and gRPC: OIDC first, then static API key.
func (c Config) Authenticator() *auth.Authenticator {
	switch {
	case c.OIDCIssuer != "":
		return auth.NewOIDC(c.OIDCIssuer, c.OIDCClientID)
	case c.APIKey != "":
		return auth.NewAPIKey(c.APIKey)
	default:
		return nil
	}
}

// LoadConfig reads configuration from environment variables with defaults.
func LoadConfig() Config {
	return Config{
		BaseConfig:        commonconfig.LoadBaseConfig(),
		RedisURL:          commonconfig.GetEnv("REDIS_URL", "redis://localhost:6379"),
		RedisPoolSize:     commonconfig.GetEnvInt("REDIS_POOL_SIZE", 0),
		RedisMinIdleConns: commonconfig.GetEnvInt("REDIS_MIN_IDLE_CONNS", 0),
	}
}
