package configs

import (
	"fmt"
	"os"

	"github.com/joho/godotenv"
)

type DBConfig struct {
	Host     string
	Port     string
	User     string
	Password string
	Name     string
	SSLMode  string
}

func (dbConfig DBConfig) DSN() string {
	return fmt.Sprintf("postgres://%s:%s@%s:%s/%s?sslmode=%s",
		dbConfig.User, dbConfig.Password, dbConfig.Host, dbConfig.Port, dbConfig.Name, dbConfig.SSLMode)
}

type RedisConfig struct {
	Host     string
	Port     string
	Password string
}

type KafkaConfig struct {
	BootstrapServers string
	TaskEventsTopic  string
	ConsumerGroupID  string
}

func (redisConfig RedisConfig) Address() string {
	return fmt.Sprintf("%s:%s", redisConfig.Host, redisConfig.Port)
}

type Config struct {
	Port             string
	AppEnv           string
	DB               DBConfig
	Redis            RedisConfig
	Kafka             KafkaConfig
	JWTAccessSecret  string
	JWTRefreshSecret string
}

func Load() *Config {
	_ = godotenv.Load()
	dbConfig := DBConfig{
		Host:     getEnv("POSTGRES_HOST", "localhost"),
		Port:     getEnv("POSTGRES_PORT", "5432"),
		User:     getEnv("POSTGRES_USER", "postgres"),
		Password: getEnv("POSTGRES_PASSWORD", ""),
		Name:     getEnv("POSTGRES_DB", "golang"),
		SSLMode:  getEnv("POSTGRES_SSLMODE", "disable"),
	}

	redisConfig := RedisConfig{
		Host:     getEnv("REDIS_HOST", "localhost"),
		Port:     getEnv("REDIS_PORT", "6379"),
		Password: getEnv("REDIS_PASSWORD", ""),
	}

	kafkaConfig := KafkaConfig{
		BootstrapServers: getEnv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094"),
		TaskEventsTopic:  getEnv("KAFKA_TASK_EVENTS_TOPIC", "task-events"),
		ConsumerGroupID:  getEnv("KAFKA_TASK_EVENTS_GROUP_ID", "task-event-printer"),
	}

	defaultSecret := getEnv("JWT_SECRET", "default_insecure_jwt_secret_change_me")

	return &Config{
		Port:             getEnv("PORT", "8080"),
		AppEnv:           getEnv("APP_ENV", "development"),
		DB:               dbConfig,
		Redis:            redisConfig,
		Kafka:             kafkaConfig,
		JWTAccessSecret:  getEnv("JWT_ACCESS_SECRET", defaultSecret+"_access"),
		JWTRefreshSecret: getEnv("JWT_REFRESH_SECRET", defaultSecret+"_refresh"),
	}
}

func getEnv(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}
