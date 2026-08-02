package config

import (
	"fmt"

	"github.com/spf13/viper"
)

type Config struct {
	Server   ServerConfig   `mapstructure:"server"`
	Metrics  MetricsConfig  `mapstructure:"metrics"`
	Etcd     EtcdConfig     `mapstructure:"etcd"`
	Pod      PodConfig      `mapstructure:"pod"`
	Database DatabaseConfig `mapstructure:"database"`
}

type ServerConfig struct {
	Mode        string `mapstructure:"mode"`
	HTTPAddr    string `mapstructure:"http_addr"`
	AdminAPIKey string `mapstructure:"admin_api_key"`
}

type MetricsConfig struct {
	Addr string `mapstructure:"addr"`
}

type EtcdConfig struct {
	Endpoint string `mapstructure:"endpoints"`
}

type PodConfig struct {
	Name string `mapstructure:"name"`
	IP   string `mapstructure:"ip"`
}

type DatabaseConfig struct {
	URL string `mapstructure:"url"`
}

func Load() (*Config, error) {
	v := viper.New()
	v.AutomaticEnv()
	v.SetDefault("server.http_addr", ":8080")
	v.SetDefault("metrics.addr", ":9090")

	_ = v.BindEnv("server.mode", "SERVER_MODE")
	_ = v.BindEnv("server.http_addr", "SERVER_HTTP_ADDR")
	_ = v.BindEnv("server.admin_api_key", "ADMIN_API_KEY")
	_ = v.BindEnv("metrics.addr", "METRICS_ADDR")
	_ = v.BindEnv("etcd.endpoints", "ETCD_ENDPOINTS")
	_ = v.BindEnv("pod.name", "POD_NAME")
	_ = v.BindEnv("pod.ip", "POD_IP")
	_ = v.BindEnv("database.url", "DATABASE_URL")

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		return nil, fmt.Errorf("failed to unmarshal config: %w", err)
	}
	return &cfg, nil
}
