package httpapi

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/domain"
)

const (
	// Safe transport limit ceilings matching internal/config/rest.go to prevent
	// integer overflow (MaxBodyBytes+1) and unbounded memory allocation.
	maxAllowedBodyBytes       int64 = 10 << 20 // 10 MiB
	maxAllowedJSONDepth       int   = 128
	maxAllowedAuthHeaderBytes int   = 16384

	maxHTTPFailureCodeLen   = 64
	maxHTTPErrorMessageLen  = 256
	maxSafeSchemaPointers   = 4
	maxSafeSchemaPointerLen = 48
)

// AdmissionLimits defines module-local bounded transport settings for the HTTP
// admission adapter. Bootstrap maps validated config values into this struct.
type AdmissionLimits struct {
	MaxBodyBytes       int64
	MaxPayloadBytes    int64
	MaxJSONDepth       int
	MaxAuthHeaderBytes int
}

// DefaultAdmissionLimits returns the reviewed PR03 development defaults.
func DefaultAdmissionLimits() AdmissionLimits {
	return AdmissionLimits{
		MaxBodyBytes:       262144,
		MaxPayloadBytes:    131072,
		MaxJSONDepth:       32,
		MaxAuthHeaderBytes: 8192,
	}
}

// Validate rejects zero, negative, overflow-prone, excessive, or contradictory transport limits.
func (l AdmissionLimits) Validate() error {
	if l.MaxBodyBytes < 1 || l.MaxBodyBytes > maxAllowedBodyBytes {
		return fmt.Errorf("MaxBodyBytes must be between 1 and %d", maxAllowedBodyBytes)
	}
	if l.MaxPayloadBytes < 1 {
		return fmt.Errorf("MaxPayloadBytes must be >= 1")
	}
	if l.MaxPayloadBytes > l.MaxBodyBytes {
		return fmt.Errorf("MaxPayloadBytes (%d) must not exceed MaxBodyBytes (%d)", l.MaxPayloadBytes, l.MaxBodyBytes)
	}
	if l.MaxJSONDepth < 2 || l.MaxJSONDepth > maxAllowedJSONDepth {
		return fmt.Errorf("MaxJSONDepth must be between 2 and %d", maxAllowedJSONDepth)
	}
	if l.MaxAuthHeaderBytes < 64 || l.MaxAuthHeaderBytes > maxAllowedAuthHeaderBytes {
		return fmt.Errorf("MaxAuthHeaderBytes must be between 64 and %d", maxAllowedAuthHeaderBytes)
	}
	return nil
}

// AdmissionHandlerConfig holds the explicit injected dependencies for the isolated
// REST admission handler. This handler is intentionally NOT registered on the live
// Foundation router until PR05 durable execution and publication gates pass.
type AdmissionHandlerConfig struct {
	Verifier              application.PrincipalVerifier
	Authorizer            application.Authorizer
	Admission             application.AdmissionPort
	Tracer                application.Tracer
	Limits                AdmissionLimits
	GenerateCorrelationID func() application.CorrelationID
}

type admissionHandler struct {
	verifier   application.PrincipalVerifier
	authorizer application.Authorizer
	admission  application.AdmissionPort
	tracer     application.Tracer
	limits     AdmissionLimits
	genCorrID  func() application.CorrelationID
}

// NewAdmissionHandler validates dependencies and constructs an isolated HTTP handler
// for POST /api/v1/jobs contract enforcement.
func NewAdmissionHandler(cfg AdmissionHandlerConfig) (http.Handler, error) {
	if cfg.Verifier == nil {
		return nil, fmt.Errorf("Verifier is required: %w", application.ErrInvalidConfig)
	}
	if cfg.Authorizer == nil {
		return nil, fmt.Errorf("Authorizer is required: %w", application.ErrInvalidConfig)
	}
	if cfg.Admission == nil {
		return nil, fmt.Errorf("Admission port is required: %w", application.ErrInvalidConfig)
	}
	if err := cfg.Limits.Validate(); err != nil {
		return nil, fmt.Errorf("invalid admission limits: %w: %v", application.ErrInvalidConfig, err)
	}
	genCorr := cfg.GenerateCorrelationID
	if genCorr == nil {
		genCorr = defaultCorrelationID
	}
	tracer := cfg.Tracer
	if tracer == nil {
		tracer = application.NopTracer{}
	}
	return &admissionHandler{
		verifier:   cfg.Verifier,
		authorizer: cfg.Authorizer,
		admission:  cfg.Admission,
		tracer:     tracer,
		limits:     cfg.Limits,
		genCorrID:  genCorr,
	}, nil
}

func (h *admissionHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	corrID := h.genCorrID()

	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeErrorJSON(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "HTTP method not allowed", corrID)
		return
	}

	// 1. Authenticate strictly BEFORE reading the request body.
	credential, err := extractBearerCredential(r.Header, h.limits.MaxAuthHeaderBytes)
	if err != nil {
		writeMappedError(w, err, corrID)
		return
	}
	principal, err := h.verifier.Verify(r.Context(), credential)
	if err != nil {
		writeMappedError(w, err, corrID)
		return
	}

	// 2. Validate Content-Encoding, Content-Type, and Idempotency-Key headers before body allocation.
	if err := validateRequestHeaders(r.Header); err != nil {
		writeMappedError(w, err, corrID)
		return
	}
	idemKey, err := extractIdempotencyKey(r.Header)
	if err != nil {
		writeMappedError(w, err, corrID)
		return
	}

	// 3. Enforce bounded body read (declared Content-Length + actual bytes streamed).
	rawBody, err := readBoundedBody(r, h.limits.MaxBodyBytes)
	if err != nil {
		writeMappedError(w, err, corrID)
		return
	}

	// 4. Strictly validate and parse the JSON object envelope and payload bounds.
	env, err := ParseAdmissionEnvelope(r.Context(), rawBody, h.limits.MaxJSONDepth, h.limits.MaxPayloadBytes)
	if err != nil {
		writeMappedError(w, err, corrID)
		return
	}
	if !env.CorrelationID.IsZero() {
		corrID = env.CorrelationID
	}

	// 5. Determine explicit authorization mode (SubmitAndReplay vs ReplayOnly).
	mode := application.AdmissionModeSubmitAndReplay
	if err := h.authorizer.AuthorizeSubmit(r.Context(), principal, env.Pipeline); err != nil {
		if !errors.Is(err, application.ErrForbidden) {
			writeMappedError(w, err, corrID)
			return
		}
		// Replay entitlement is never create entitlement: allow entry ONLY in ReplayOnly
		// mode if the principal retains read-own entitlement for a historical job.
		ownRes := application.ResourceOwnership{Owner: principal.Key(), Pipeline: env.Pipeline}
		if replayErr := h.authorizer.AuthorizeReplay(r.Context(), principal, ownRes); replayErr != nil {
			writeMappedError(w, application.ErrForbidden, corrID)
			return
		}
		mode = application.AdmissionModeReplayOnly
	}

	// 6. Compute exact raw-body SHA-256 fingerprint (strictly excluding headers and traceparent).
	fingerprint := application.ComputeBodyFingerprint(rawBody)

	// 6b. Start server-governed HTTP span with validated incoming W3C traceparent (Decision V).
	incomingTP := extractTraceParent(r.Header)
	spanCtx, span, spanTP := h.tracer.StartHTTPSpan(r.Context(), "POST /api/v1/jobs", incomingTP)
	defer span.End()

	cmd, err := application.NewAdmissionCommandWithMode(
		principal,
		env.Pipeline,
		idemKey,
		fingerprint,
		env.Payload,
		env.Metadata,
		corrID,
		mode,
	)
	if err != nil {
		span.SetStatusError("INVALID_COMMAND")
		writeMappedError(w, err, corrID)
		return
	}
	if !spanTP.IsZero() {
		cmd = cmd.WithTraceParent(spanTP)
	}

	// 7. Invoke narrow application admission port and validate/map classified outcomes.
	outcome, err := h.admission.Admit(spanCtx, cmd)
	if err != nil {
		span.SetStatusError("ADMISSION_ERROR")
		writeMappedError(w, err, corrID)
		return
	}

	// Defense-in-depth (F04): a ReplayOnly request must NEVER yield a Created (202) response.
	if mode == application.AdmissionModeReplayOnly && outcome.Status == application.AdmissionStatusCreated {
		writeErrorJSON(w, http.StatusInternalServerError, "INTERNAL_ERROR", "invalid admission outcome for replay-only request", corrID)
		return
	}

	var status int
	switch outcome.Status {
	case application.AdmissionStatusCreated:
		status = http.StatusAccepted
	case application.AdmissionStatusReplayed:
		status = http.StatusOK
	default:
		writeErrorJSON(w, http.StatusInternalServerError, "INTERNAL_ERROR", "unexpected admission outcome", corrID)
		return
	}

	canonicalURL, err := validateJobSnapshot(outcome.Status, outcome.Job, env.Pipeline)
	if err != nil {
		writeErrorJSON(w, http.StatusInternalServerError, "INTERNAL_ERROR", "invalid admission response snapshot", corrID)
		return
	}
	outcome.Job.StatusURL = canonicalURL

	w.Header().Set("Location", canonicalURL)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(jobResponseFromSnapshot(outcome.Job))
}

// validateJobSnapshot enforces F06/F11 response invariants: valid canonical JobID
// (rejecting "."/".." segments) and JobState, canonical relative StatusURL,
// required matching pipeline identity, Created-outcome snapshot semantics,
// non-negative attempt counts, and validated optional revision/correlation/timestamps/failure_code.
func validateJobSnapshot(outcomeStatus application.AdmissionStatus, snap application.JobSnapshot, requestedPipeline domain.PipelineID) (string, error) {
	canonicalURL, err := application.CanonicalJobStatusURL(snap.JobID)
	if err != nil {
		return "", err
	}
	if !snap.Status.IsValid() {
		return "", fmt.Errorf("invalid job status")
	}
	if snap.StatusURL != "" && snap.StatusURL != canonicalURL {
		return "", fmt.Errorf("non-canonical status_url")
	}
	if snap.Pipeline.IsZero() || snap.Pipeline != requestedPipeline {
		return "", fmt.Errorf("snapshot pipeline missing or mismatched")
	}
	if snap.ProcessingAttempts < 0 || snap.PublicationAttempts < 0 {
		return "", fmt.Errorf("negative attempt count")
	}
	if outcomeStatus == application.AdmissionStatusCreated {
		if snap.Status != domain.JobStateAccepted {
			return "", fmt.Errorf("created outcome must have ACCEPTED status")
		}
		if snap.ProcessingAttempts != 0 || snap.PublicationAttempts != 0 || snap.FailureCode != nil {
			return "", fmt.Errorf("created outcome must not carry attempts or failure_code")
		}
	}
	if !snap.Revision.IsZero() {
		if err := snap.Revision.Validate(); err != nil {
			return "", fmt.Errorf("invalid snapshot revision")
		}
	}
	if !snap.CorrelationID.IsZero() {
		if err := snap.CorrelationID.Validate(); err != nil {
			return "", fmt.Errorf("invalid snapshot correlation_id")
		}
	}
	if !snap.CreatedAt.IsZero() && !snap.UpdatedAt.IsZero() && snap.UpdatedAt.Before(snap.CreatedAt) {
		return "", fmt.Errorf("snapshot updated_at precedes created_at")
	}
	if snap.FailureCode != nil {
		if !isSafeFailureCode(*snap.FailureCode) {
			return "", fmt.Errorf("unsafe failure_code")
		}
		if snap.Status == domain.JobStateAccepted || snap.Status == domain.JobStateCompleted {
			return "", fmt.Errorf("failure_code not allowed for status %s", snap.Status)
		}
	}
	return canonicalURL, nil
}

func isSafeFailureCode(code string) bool {
	if len(code) == 0 || len(code) > maxHTTPFailureCodeLen {
		return false
	}
	for i := 0; i < len(code); i++ {
		c := code[i]
		isAlpha := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		isDigit := c >= '0' && c <= '9'
		isAllowed := c == '_' || c == '-' || c == '.' || c == ':'
		if !isAlpha && !isDigit && !isAllowed {
			return false
		}
	}
	return true
}

func extractBearerCredential(headers http.Header, maxBytes int) (string, error) {
	vals := headers.Values("Authorization")
	if len(vals) != 1 {
		return "", fmt.Errorf("missing or ambiguous Authorization header: %w", application.ErrUnauthenticated)
	}
	raw := vals[0]
	if len(raw) == 0 || len(raw) > maxBytes {
		return "", fmt.Errorf("invalid Authorization header length: %w", application.ErrUnauthenticated)
	}
	const prefix = "Bearer "
	if len(raw) <= len(prefix) || !strings.EqualFold(raw[:len(prefix)], prefix) {
		return "", fmt.Errorf("Authorization header must use Bearer scheme: %w", application.ErrUnauthenticated)
	}
	token := raw[len(prefix):]
	if len(token) == 0 || strings.ContainsAny(token, " \t\r\n") {
		return "", fmt.Errorf("malformed Bearer credential: %w", application.ErrUnauthenticated)
	}
	return token, nil
}

func validateRequestHeaders(headers http.Header) error {
	if encVals := headers.Values("Content-Encoding"); len(encVals) > 0 {
		for _, v := range encVals {
			if strings.TrimSpace(v) != "" {
				return fmt.Errorf("Content-Encoding is not supported: %w", application.ErrUnsupportedMediaType)
			}
		}
		return fmt.Errorf("Content-Encoding is not supported: %w", application.ErrUnsupportedMediaType)
	}

	ctVals := headers.Values("Content-Type")
	if len(ctVals) != 1 {
		return fmt.Errorf("single Content-Type header required: %w", application.ErrUnsupportedMediaType)
	}
	mediaType, params, err := mime.ParseMediaType(ctVals[0])
	if err != nil || mediaType != "application/json" {
		return fmt.Errorf("Content-Type must be application/json: %w", application.ErrUnsupportedMediaType)
	}
	for k, v := range params {
		if k != "charset" || !strings.EqualFold(v, "utf-8") {
			return fmt.Errorf("unsupported Content-Type parameter: %w", application.ErrUnsupportedMediaType)
		}
	}
	return nil
}

func extractIdempotencyKey(headers http.Header) (application.IdempotencyKey, error) {
	vals := headers.Values("Idempotency-Key")
	if len(vals) != 1 {
		return application.IdempotencyKey{}, fmt.Errorf("single Idempotency-Key header is required: %w", application.ErrInvalidEnvelope)
	}
	return application.ParseIdempotencyKey(vals[0])
}

func readBoundedBody(r *http.Request, maxBytes int64) ([]byte, error) {
	if r.Body == nil {
		return nil, fmt.Errorf("empty request body: %w", application.ErrInvalidInput)
	}
	if r.ContentLength > maxBytes {
		return nil, fmt.Errorf("request body exceeds maximum %d bytes: %w", maxBytes, application.ErrPayloadTooLarge)
	}
	limited := io.LimitReader(r.Body, maxBytes+1)
	raw, err := io.ReadAll(limited)
	if err != nil {
		return nil, fmt.Errorf("failed to read request body: %w", application.ErrInvalidInput)
	}
	if int64(len(raw)) > maxBytes {
		return nil, fmt.Errorf("request body exceeds maximum %d bytes: %w", maxBytes, application.ErrPayloadTooLarge)
	}
	return raw, nil
}

func writeMappedError(w http.ResponseWriter, err error, corrID application.CorrelationID) {
	var retryErr *application.RetryAfterError
	if errors.As(err, &retryErr) && retryErr.RetryAfter > 0 {
		secs := int(retryErr.RetryAfter / time.Second)
		if secs < 1 {
			secs = 1
		}
		w.Header().Set("Retry-After", strconv.Itoa(secs))
	}

	var schemaErr *application.SchemaValidationError
	if errors.As(err, &schemaErr) {
		msg := formatSanitizedSchemaMessage(schemaErr.Pointers)
		writeErrorJSON(w, http.StatusUnprocessableEntity, "SCHEMA_VIOLATION", msg, corrID)
		return
	}

	switch {
	case errors.Is(err, application.ErrUnauthenticated):
		w.Header().Set("WWW-Authenticate", "Bearer")
		writeErrorJSON(w, http.StatusUnauthorized, "UNAUTHENTICATED", "authentication required", corrID)
	case errors.Is(err, application.ErrForbidden):
		writeErrorJSON(w, http.StatusForbidden, "FORBIDDEN", "operation not permitted", corrID)
	case errors.Is(err, application.ErrNotFound):
		writeErrorJSON(w, http.StatusNotFound, "NOT_FOUND", "resource not found", corrID)
	case errors.Is(err, application.ErrPayloadPurged):
		writeErrorJSON(w, http.StatusGone, "PAYLOAD_PURGED", "authorized payload has been purged under retention policy", corrID)
	case errors.Is(err, application.ErrIdempotencyConflict):
		writeErrorJSON(w, http.StatusConflict, "IDEMPOTENCY_CONFLICT", "idempotency key reused with conflicting request body", corrID)
	case errors.Is(err, application.ErrPipelineDisabled):
		writeErrorJSON(w, http.StatusConflict, "PIPELINE_DISABLED", "pipeline is disabled for new submissions", corrID)
	case errors.Is(err, application.ErrStaleGeneration):
		writeErrorJSON(w, http.StatusConflict, "STALE_GENERATION", "expected generation does not match current failed generation", corrID)
	case errors.Is(err, application.ErrResultNotReady):
		writeErrorJSON(w, http.StatusConflict, "RESULT_NOT_READY", "job result is not available in the current job state", corrID)
	case errors.Is(err, application.ErrInvalidState):
		writeErrorJSON(w, http.StatusConflict, "INVALID_STATE", "operation not allowed in current state", corrID)
	case errors.Is(err, application.ErrPayloadTooLarge):
		writeErrorJSON(w, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "request body or payload exceeds configured limit", corrID)
	case errors.Is(err, application.ErrUnsupportedMediaType):
		writeErrorJSON(w, http.StatusUnsupportedMediaType, "UNSUPPORTED_MEDIA_TYPE", "unsupported content type or encoding", corrID)
	case errors.Is(err, application.ErrSchemaViolation):
		writeErrorJSON(w, http.StatusUnprocessableEntity, "SCHEMA_VIOLATION", "payload failed schema validation", corrID)
	case errors.Is(err, application.ErrCapacityExceeded):
		writeErrorJSON(w, http.StatusTooManyRequests, "CAPACITY_EXCEEDED", "admission capacity exceeded", corrID)
	case errors.Is(err, application.ErrCapacityDrift):
		writeErrorJSON(w, http.StatusServiceUnavailable, "CAPACITY_UNAVAILABLE", "durable admission paused pending capacity reconciliation", corrID)
	case errors.Is(err, application.ErrDependencyUnavailable), errors.Is(err, application.ErrAmbiguousCommit):
		writeErrorJSON(w, http.StatusServiceUnavailable, "DEPENDENCY_UNAVAILABLE", "durable operation temporarily unavailable or commit outcome unresolved", corrID)
	case errors.Is(err, application.ErrInvalidCursor):
		writeErrorJSON(w, http.StatusBadRequest, "INVALID_CURSOR", "malformed, expired, or mismatched pagination cursor", corrID)
	case errors.Is(err, application.ErrInvalidQuery):
		writeErrorJSON(w, http.StatusBadRequest, "INVALID_QUERY", "invalid query parameter, filter, limit, or time range", corrID)
	case errors.Is(err, application.ErrInvalidEnvelope):
		writeErrorJSON(w, http.StatusBadRequest, "INVALID_ENVELOPE", "request violates envelope contract", corrID)
	case errors.Is(err, application.ErrInvalidInput):
		writeErrorJSON(w, http.StatusBadRequest, "INVALID_JSON", "malformed or invalid JSON request", corrID)
	case errors.Is(err, application.ErrArtifactCorrupt):
		writeErrorJSON(w, http.StatusInternalServerError, "INTERNAL_ERROR", "internal server error", corrID)
	default:
		writeErrorJSON(w, http.StatusInternalServerError, "INTERNAL_ERROR", "internal server error", corrID)
	}
}

// formatSanitizedSchemaMessage bounds pointer count and strips unsafe or potentially
// attacker-crafted characters before emitting a 422 message.
func formatSanitizedSchemaMessage(pointers []string) string {
	const base = "payload failed schema validation"
	if len(pointers) == 0 {
		return base
	}
	var safe []string
	for _, p := range pointers {
		if len(safe) >= maxSafeSchemaPointers {
			break
		}
		if isSafeSchemaPointer(p) {
			safe = append(safe, p)
		}
	}
	if len(safe) == 0 {
		return base
	}
	msg := base + " at: " + strings.Join(safe, ", ")
	if len(msg) > maxHTTPErrorMessageLen {
		return base
	}
	return msg
}

func isSafeSchemaPointer(p string) bool {
	if len(p) == 0 || len(p) > maxSafeSchemaPointerLen || p[0] != '/' {
		return false
	}
	for i := 0; i < len(p); i++ {
		c := p[i]
		isAlpha := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		isDigit := c >= '0' && c <= '9'
		isAllowed := c == '/' || c == '_' || c == '-' || c == '.'
		if !isAlpha && !isDigit && !isAllowed {
			return false
		}
	}
	return true
}

func sanitizeErrorMessage(msg string) string {
	var b strings.Builder
	b.Grow(min(len(msg), maxHTTPErrorMessageLen))
	for i := 0; i < len(msg) && b.Len() < maxHTTPErrorMessageLen; i++ {
		c := msg[i]
		if c >= 0x20 && c <= 0x7e {
			b.WriteByte(c)
		} else {
			b.WriteByte(' ')
		}
	}
	return strings.TrimSpace(b.String())
}

func writeErrorJSON(w http.ResponseWriter, status int, code, message string, corrID application.CorrelationID) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(ErrorResponse{
		Code:          code,
		Message:       sanitizeErrorMessage(message),
		CorrelationID: corrID.String(),
	})
}

func defaultCorrelationID() application.CorrelationID {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return application.CorrelationID("req-fallback")
	}
	return application.CorrelationID("req-" + hex.EncodeToString(b[:]))
}
