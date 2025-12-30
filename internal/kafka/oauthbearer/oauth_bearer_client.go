// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package oauthbearer // import "github.com/SigNoz/signoz-otel-collector/internal/kafka/oauthbearer"

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/IBM/sarama"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
)

const (
	Mechanism = "OAUTHBEARER"
)

// OAuthBearerClient implements sarama's SASL mechanism for OAuth Bearer authentication
type OAuthBearerClient struct {
	tokenSource oauth2.TokenSource
	token       *oauth2.Token
	tokenMutex  sync.RWMutex
	expiry      time.Time
}

// OAuthBearerConfig holds configuration for OAuth Bearer authentication
type OAuthBearerConfig struct {
	// Scopes are the OAuth2 scopes to request (optional)
	Scopes []string `mapstructure:"scopes"`
}

// TokenProvider implements sarama.AccessTokenProvider for OAuth Bearer authentication
type TokenProvider struct {
	tokenSource         oauth2.TokenSource
	token               *oauth2.Token
	tokenMutex          sync.RWMutex
	expiry              time.Time
	serviceAccountEmail string
}

// NewTokenProvider creates a new AccessTokenProvider for OAuth Bearer authentication
func NewTokenProvider(config OAuthBearerConfig) (sarama.AccessTokenProvider, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Default scopes for Google Cloud Platform
	scopes := []string{"https://www.googleapis.com/auth/cloud-platform"}
	if len(config.Scopes) > 0 {
		scopes = config.Scopes
		fmt.Printf("[OAUTHBEARER-RECEIVER] Using custom scopes: %v\n", scopes)
	} else {
		fmt.Printf("[OAUTHBEARER-RECEIVER] Using default scope: %v\n", scopes)
	}

	// Use Application Default Credentials (ADC) to get OAuth2 access token
	// This is what Google Managed Kafka expects for OAUTHBEARER
	creds, err := google.FindDefaultCredentials(ctx, scopes...)
	if err != nil {
		fmt.Printf("[OAUTHBEARER-RECEIVER] Failed to find default Google credentials: %v\n", err)
		return nil, fmt.Errorf("failed to find default Google credentials: %w", err)
	}

	tp := &TokenProvider{
		tokenSource: creds.TokenSource,
	}

	// Determine the service account email
	var serviceAccountEmail string
	// Try to get email from JSON key first (for local dev/non-WI environments)
	if creds.JSON != nil {
		var data struct {
			ClientEmail string `json:"client_email"`
		}
		if err := json.Unmarshal(creds.JSON, &data); err == nil && data.ClientEmail != "" {
			serviceAccountEmail = data.ClientEmail
		}
	}

	// If not found in JSON, assume Workload Identity and get from metadata server
	if serviceAccountEmail == "" {
		serviceAccountEmail, err = tp.getEmailFromMetadataServer()
		if err != nil {
			fmt.Printf("[OAUTHBEARER-RECEIVER] Failed to fetch service account email from metadata server: %v\n", err)
			return nil, fmt.Errorf("failed to fetch service account email from metadata server: %w", err)
		}
	}

	if serviceAccountEmail == "" {
		return nil, fmt.Errorf("cannot determine service account email. Please check the credentials file or the workload identity setup")
	}

	tp.serviceAccountEmail = serviceAccountEmail
	fmt.Printf("[OAUTHBEARER-RECEIVER] Successfully created Google token provider. Service account: %s\n", serviceAccountEmail)

	return tp, nil
}

// Token returns a Google Managed Kafka compatible OAUTHBEARER token
func (tp *TokenProvider) Token() (*sarama.AccessToken, error) {
	token, err := tp.getToken()
	if err != nil {
		fmt.Printf("[OAUTHBEARER-RECEIVER] Failed to get token: %v\n", err)
		return nil, err
	}

	if token == nil {
		fmt.Printf("[OAUTHBEARER-RECEIVER] Token is nil\n")
		return nil, fmt.Errorf("token is nil")
	}

	if token.AccessToken == "" {
		fmt.Printf("[OAUTHBEARER-RECEIVER] AccessToken is empty\n")
		return nil, fmt.Errorf("access token is empty")
	}

	// Create Google Managed Kafka compatible OAUTHBEARER token
	// This follows the format from Google's official examples:
	// base64(header).base64(payload).base64(access_token)
	kafkaToken, err := tp.buildKafkaOAuthToken(token)
	if err != nil {
		fmt.Printf("[OAUTHBEARER-RECEIVER] Failed to build Kafka OAuth token: %v\n", err)
		return nil, fmt.Errorf("failed to build Kafka OAuth token: %w", err)
	}

	fmt.Printf("[OAUTHBEARER-RECEIVER] Token retrieved and formatted successfully. Token length: %d, Expiry: %v\n",
		len(kafkaToken), token.Expiry)

	// Google Managed Kafka requires RFC 7628 compliant format
	// and does NOT support custom SASL extensions
	// Extensions must be nil
	return &sarama.AccessToken{
		Token:      kafkaToken,
		Extensions: nil, // Must be nil for Google Managed Kafka
	}, nil
}

// buildKafkaOAuthToken creates the special Google Managed Kafka OAUTHBEARER token format
// Based on Google's official implementation: header.payload.access_token (all base64 encoded)
func (tp *TokenProvider) buildKafkaOAuthToken(token *oauth2.Token) (string, error) {
	// Create JWT header (standard OAuth2 JWT header)
	header := map[string]interface{}{
		"typ": "JWT",
		"alg": "GOOG_OAUTH2_TOKEN",
	}

	headerJSON, err := json.Marshal(header)
	if err != nil {
		return "", fmt.Errorf("failed to marshal header: %w", err)
	}

	// Create JWT payload with Google-specific claims
	now := time.Now().UTC()
	payload := map[string]interface{}{
		"iss":   "Google",
		"sub":   tp.serviceAccountEmail,
		"scope": "kafka",
		"iat":   now.Unix(),
		"exp":   token.Expiry.Unix(),
	}

	payloadJSON, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("failed to marshal payload: %w", err)
	}

	// Base64 encode each component (without padding, as per Google's implementation)
	encodedHeader := base64.RawURLEncoding.EncodeToString(headerJSON)
	encodedPayload := base64.RawURLEncoding.EncodeToString(payloadJSON)
	encodedToken := base64.RawURLEncoding.EncodeToString([]byte(token.AccessToken))

	// Combine in the format expected by Google Managed Kafka
	kafkaToken := fmt.Sprintf("%s.%s.%s", encodedHeader, encodedPayload, encodedToken)

	return kafkaToken, nil
}

// getEmailFromMetadataServer fetches the service account email from the GKE metadata server
func (tp *TokenProvider) getEmailFromMetadataServer() (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, "GET", "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/email", nil)
	if err != nil {
		return "", fmt.Errorf("failed to create metadata server request: %w", err)
	}

	req.Header.Set("Metadata-Flavor", "Google")
	client := &http.Client{}

	resp, err := client.Do(req)
	if err != nil {
		return "", fmt.Errorf("failed to contact metadata server: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, readErr := io.ReadAll(resp.Body)
		if readErr != nil {
			return "", fmt.Errorf("metadata server returned non-200 status: %s and failed to read body: %v", resp.Status, readErr)
		}
		return "", fmt.Errorf("metadata server returned non-200 status: %s (body: %s)", resp.Status, string(body))
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", fmt.Errorf("failed to read metadata server response: %w", err)
	}

	return string(body), nil
}

// getToken retrieves a valid OAuth token, refreshing if necessary
func (tp *TokenProvider) getToken() (*oauth2.Token, error) {
	tp.tokenMutex.RLock()
	// Check if we have a valid token
	if tp.token != nil && time.Now().Before(tp.expiry) {
		token := tp.token
		tp.tokenMutex.RUnlock()
		return token, nil
	}
	tp.tokenMutex.RUnlock()

	// Need to get a new token
	tp.tokenMutex.Lock()
	defer tp.tokenMutex.Unlock()

	// Double-check after acquiring write lock
	if tp.token != nil && time.Now().Before(tp.expiry) {
		return tp.token, nil
	}

	// Get a new token
	fmt.Printf("[OAUTHBEARER-RECEIVER] Requesting new token from token source...\n")
	token, err := tp.tokenSource.Token()
	if err != nil {
		fmt.Printf("[OAUTHBEARER-RECEIVER] Failed to get token from token source: %v\n", err)
		return nil, err
	}
	fmt.Printf("[OAUTHBEARER-RECEIVER] Successfully obtained token from token source. Token length: %d, Expiry: %v\n",
		len(token.AccessToken), token.Expiry)

	tp.token = token
	// Set expiry to slightly before token expiry to avoid using expired tokens
	if token.Expiry.IsZero() {
		// If no expiry is set, refresh after 50 minutes
		tp.expiry = time.Now().Add(50 * time.Minute)
	} else {
		// Refresh 5 minutes before expiry
		tp.expiry = token.Expiry.Add(-5 * time.Minute)
	}

	return token, nil
}

// NewOAuthBearerClient creates a new OAuth Bearer SASL client using Google workload identity
func NewOAuthBearerClient(config OAuthBearerConfig) (sarama.SCRAMClient, error) {
	ctx := context.Background()

	var tokenSource oauth2.TokenSource
	var err error

	// Use Google DefaultTokenSource which automatically detects workload identity
	// when running in GKE with workload identity configured
	if len(config.Scopes) > 0 {
		tokenSource, err = google.DefaultTokenSource(ctx, config.Scopes...)
	} else {
		// Default scope for Google Cloud
		tokenSource, err = google.DefaultTokenSource(ctx, "https://www.googleapis.com/auth/cloud-platform")
	}

	if err != nil {
		return nil, fmt.Errorf("failed to create Google token source: %w", err)
	}

	return &OAuthBearerClient{
		tokenSource: tokenSource,
	}, nil
}

// Begin initializes the OAuth Bearer authentication
func (c *OAuthBearerClient) Begin(username, password, _ string) error {
	// For OAuth Bearer, username and password are not used
	return nil
}

// Step performs the OAuth Bearer authentication step
func (c *OAuthBearerClient) Step(challenge string) (string, error) {
	// OAuth Bearer authentication is a single step
	// The challenge should be empty for the initial request
	if challenge != "" {
		return "", fmt.Errorf("unexpected challenge in OAuth Bearer authentication")
	}

	// Get or refresh the token
	token, err := c.getToken()
	if err != nil {
		return "", fmt.Errorf("failed to get OAuth token: %w", err)
	}

	// Build the OAuth Bearer token message
	// Format: n, auth=Bearer <token>, <extensions>
	// For Kafka OAuth Bearer, we use the format specified in RFC 7628
	message := fmt.Sprintf("n, auth=Bearer %s\x01\x01", token.AccessToken)

	return message, nil
}

// Done returns true when authentication is complete
func (c *OAuthBearerClient) Done() bool {
	return true
}

// getToken retrieves a valid OAuth token, refreshing if necessary
func (c *OAuthBearerClient) getToken() (*oauth2.Token, error) {
	c.tokenMutex.RLock()
	// Check if we have a valid token
	if c.token != nil && time.Now().Before(c.expiry) {
		token := c.token
		c.tokenMutex.RUnlock()
		return token, nil
	}
	c.tokenMutex.RUnlock()

	// Need to get a new token
	c.tokenMutex.Lock()
	defer c.tokenMutex.Unlock()

	// Double-check after acquiring write lock
	if c.token != nil && time.Now().Before(c.expiry) {
		return c.token, nil
	}

	// Get a new token
	token, err := c.tokenSource.Token()
	if err != nil {
		return nil, err
	}

	c.token = token
	// Set expiry to slightly before token expiry to avoid using expired tokens
	if token.Expiry.IsZero() {
		// If no expiry is set, refresh after 50 minutes
		c.expiry = time.Now().Add(50 * time.Minute)
	} else {
		// Refresh 5 minutes before expiry
		c.expiry = token.Expiry.Add(-5 * time.Minute)
	}

	return token, nil
}
