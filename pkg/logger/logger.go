// Package logger provides a thin constructor around zap so every service emits
// structured, leveled logs in a consistent format. Keeping this in pkg/ (rather
// than internal/) signals it is safe for any future companion module to import.
package logger

import (
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// New builds a production logger. When dev is true it uses a human-readable
// console encoder; otherwise it emits JSON suitable for log aggregation. The
// service name is attached to every line so logs from different binaries can be
// distinguished in a shared pipeline.
func New(service string, dev bool) (*zap.Logger, error) {
	var cfg zap.Config
	if dev {
		cfg = zap.NewDevelopmentConfig()
		cfg.EncoderConfig.EncodeLevel = zapcore.CapitalColorLevelEncoder
	} else {
		cfg = zap.NewProductionConfig()
		cfg.EncoderConfig.TimeKey = "ts"
		cfg.EncoderConfig.EncodeTime = zapcore.ISO8601TimeEncoder
	}
	l, err := cfg.Build()
	if err != nil {
		return nil, err
	}
	return l.With(zap.String("service", service)), nil
}
