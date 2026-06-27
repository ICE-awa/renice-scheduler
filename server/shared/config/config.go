package config

import (
	"fmt"
	"github.com/spf13/viper"
)

type Config struct {
	Server ServerConfig `mapstructure:"server"`
	Etcd   EtcdConfig   `mapstructure:"etcd"`
	Pod    PodConfig    `mapstructure:"pod"`
}

type ServerConfig struct {
	Mode string `mapstructure:"mode"`
}

type EtcdConfig struct {
	Endpoint string `mapstructure:"endpoints"`
}

type PodConfig struct {
	Name string `mapstructure:"name"`
	IP   string `mapstructure:"ip"`
}

func Load() (*Config, error) {
	v := viper.New()
	v.AutomaticEnv()

	_ = v.BindEnv("server.mode", "SERVER_MODE")
	_ = v.BindEnv("etcd.endpoints", "ETCD_ENDPOINTS")
	_ = v.BindEnv("pod.name", "POD_NAME")
	_ = v.BindEnv("pod.ip", "POD_IP")

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		return nil, fmt.Errorf("failed to unmarshal config: %w", err)
	}
	return &cfg, nil
}
