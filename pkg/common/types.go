package common

import (
	"context"
	"time"
)

// TelemetryType represents the type of telemetry data
type TelemetryType string

const (
	TelemetryMetric  TelemetryType = "metric"
	TelemetryLog     TelemetryType = "log"
	TelemetryTrace   TelemetryType = "trace"
	TelemetryEvent   TelemetryType = "event"
	TelemetryProfile TelemetryType = "profile"
)

// Metric represents a single metric data point
type Metric struct {
	Name      string
	Value     float64
	Labels    map[string]string
	Timestamp time.Time
	Type      MetricType
}

// MetricType represents the type of metric
type MetricType string

const (
	MetricCounter   MetricType = "counter"
	MetricGauge     MetricType = "gauge"
	MetricHistogram MetricType = "histogram"
	MetricSummary   MetricType = "summary"
)

// LogEntry represents a structured log entry
type LogEntry struct {
	Timestamp  time.Time
	Level      LogLevel
	Message    string
	Fields     map[string]interface{}
	TraceID    string
	SpanID     string
	ServiceName string
}

// LogLevel represents log severity
type LogLevel string

const (
	LogDebug LogLevel = "debug"
	LogInfo  LogLevel = "info"
	LogWarn  LogLevel = "warn"
	LogError LogLevel = "error"
	LogFatal LogLevel = "fatal"
)

// Span represents a distributed trace span
type Span struct {
	TraceID      string
	SpanID       string
	ParentSpanID string
	Name         string
	StartTime    time.Time
	EndTime      time.Time
	Attributes   map[string]interface{}
	Events       []SpanEvent
	Status       SpanStatus
}

// SpanEvent represents an event within a span
type SpanEvent struct {
	Name       string
	Timestamp  time.Time
	Attributes map[string]interface{}
}

// SpanStatus represents the status of a span
type SpanStatus struct {
	Code    StatusCode
	Message string
}

// StatusCode represents span status codes
type StatusCode int

const (
	StatusUnset StatusCode = 0
	StatusOK    StatusCode = 1
	StatusError StatusCode = 2
)

// Event represents a discrete event in the system
type Event struct {
	ID         string
	Type       string
	Timestamp  time.Time
	Source     string
	Attributes map[string]interface{}
	TraceID    string
}

// Profile represents profiling data
type Profile struct {
	Type      ProfileType
	Timestamp time.Time
	Duration  time.Duration
	Data      []byte
	Labels    map[string]string
}

// ProfileType represents the type of profile
type ProfileType string

const (
	ProfileCPU    ProfileType = "cpu"
	ProfileMemory ProfileType = "memory"
	ProfileBlock  ProfileType = "block"
	ProfileMutex  ProfileType = "mutex"
	ProfileGoroutine ProfileType = "goroutine"
)

// TelemetryData is a unified interface for all telemetry types
type TelemetryData interface {
	GetType() TelemetryType
	GetTimestamp() time.Time
}

func (m *Metric) GetType() TelemetryType    { return TelemetryMetric }
func (m *Metric) GetTimestamp() time.Time   { return m.Timestamp }
func (l *LogEntry) GetType() TelemetryType  { return TelemetryLog }
func (l *LogEntry) GetTimestamp() time.Time { return l.Timestamp }
func (s *Span) GetType() TelemetryType      { return TelemetryTrace }
func (s *Span) GetTimestamp() time.Time     { return s.StartTime }
func (e *Event) GetType() TelemetryType     { return TelemetryEvent }
func (e *Event) GetTimestamp() time.Time    { return e.Timestamp }
func (p *Profile) GetType() TelemetryType   { return TelemetryProfile }
func (p *Profile) GetTimestamp() time.Time  { return p.Timestamp }

// Collector is an interface for collecting telemetry data
type Collector interface {
	Collect(ctx context.Context, data TelemetryData) error
	Flush(ctx context.Context) error
	Close() error
}

// Exporter is an interface for exporting telemetry data
type Exporter interface {
	Export(ctx context.Context, data []TelemetryData) error
	Close() error
}

// Processor is an interface for processing telemetry data
type Processor interface {
	Process(ctx context.Context, data TelemetryData) (TelemetryData, error)
}
