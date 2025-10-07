// Unless explicitly stated otherwise all files in this repository are licensed under the MIT License.
//
// This product includes software developed at Datadog (https://www.datadoghq.com/). Copyright 2024 Datadog, Inc.

package clientpool

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"sync"
	"time"

	"github.com/temporalio/temporal-worker-controller/api/v1alpha1"
	sdkclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/log"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	runtimeclient "sigs.k8s.io/controller-runtime/pkg/client"
)

type ClientPoolKey struct {
	HostPort        string
	Namespace       string
	MutualTLSSecret string // Include secret name in key to invalidate cache when the secret name changes
	APIKeySecret    string // Include API key secret name in key to invalidate cache when the secret name changes
}

type ClientInfo struct {
	client     sdkclient.Client
	tls        *tls.Config // Storing the TLS config associated with the client to check certificate expiration. If the certificate is expired, a new client will be created.
	expiryTime time.Time   // Effective expiration time (cert.NotAfter - buffer) for efficient expiration checking
}

type ClientPool struct {
	mux       sync.RWMutex
	logger    log.Logger
	clients   map[ClientPoolKey]ClientInfo
	k8sClient runtimeclient.Client
}

func New(l log.Logger, c runtimeclient.Client) *ClientPool {
	return &ClientPool{
		logger:    l,
		clients:   make(map[ClientPoolKey]ClientInfo),
		k8sClient: c,
	}
}

func (cp *ClientPool) GetSDKClient(key ClientPoolKey, withMTLS bool) (sdkclient.Client, bool) {
	cp.mux.RLock()
	defer cp.mux.RUnlock()

	info, ok := cp.clients[key]
	if !ok {
		return nil, false
	}

	if withMTLS {
		// Check if any certificate is expired
		expired, err := isCertificateExpired(info.expiryTime)
		if err != nil {
			cp.logger.Error("Error checking certificate expiration", "error", err)
			return nil, false
		}
		if expired {
			cp.logger.Warn("Certificate is expired or is going to expire soon")
			return nil, false
		}
	}

	return info.client, true
}

type NewClientOptions struct {
	TemporalNamespace string
	K8sNamespace      string
	Spec              v1alpha1.TemporalConnectionSpec
}

func (cp *ClientPool) UpsertClient(ctx context.Context, opts NewClientOptions) (sdkclient.Client, error) {
	clientOpts := sdkclient.Options{
		Logger:    cp.logger,
		HostPort:  opts.Spec.HostPort,
		Namespace: opts.TemporalNamespace,
	}

	var pemCert []byte
	var expiryTime time.Time

	// Get the connection secret if it exists
	if opts.Spec.MutualTLSSecretRef != nil {
		var secret corev1.Secret
		if err := cp.k8sClient.Get(ctx, types.NamespacedName{
			Name:      opts.Spec.MutualTLSSecretRef.Name,
			Namespace: opts.K8sNamespace,
		}, &secret); err != nil {
			return nil, err
		}
		if secret.Type != corev1.SecretTypeTLS {
			err := fmt.Errorf("secret %s must be of type kubernetes.io/tls", secret.Name)
			return nil, err
		}

		// Extract the certificate to calculate the effective expiration time
		pemCert = secret.Data["tls.crt"]

		// Check if certificate is expired before creating the client
		exp, err := calculateCertificateExpirationTime(pemCert, 5*time.Minute)
		if err != nil {
			return nil, fmt.Errorf("failed to check certificate expiration: %v", err)
		}
		expired, err := isCertificateExpired(exp)
		if err != nil {
			return nil, fmt.Errorf("failed to check certificate expiration: %v", err)
		}
		if expired {
			return nil, fmt.Errorf("certificate is expired or is going to expire soon")
		}

		cert, err := tls.X509KeyPair(secret.Data["tls.crt"], secret.Data["tls.key"])
		if err != nil {
			return nil, err
		}
		clientOpts.ConnectionOptions.TLS = &tls.Config{
			Certificates: []tls.Certificate{cert},
		}
		expiryTime = exp
	}

	// Handle API key authentication if provided
	if opts.Spec.APIKeySecretRef != nil {
		var secret corev1.Secret
		if err := cp.k8sClient.Get(ctx, types.NamespacedName{
			Name:      opts.Spec.APIKeySecretRef.Name,
			Namespace: opts.K8sNamespace,
		}, &secret); err != nil {
			return nil, err
		}

		apiKeyBytes, exists := secret.Data[opts.Spec.APIKeySecretRef.Key]
		if !exists {
			return nil, fmt.Errorf("key %s not found in secret %s", opts.Spec.APIKeySecretRef.Key, opts.Spec.APIKeySecretRef.Name)
		}

		apiKey := string(apiKeyBytes)
		if apiKey == "" {
			return nil, fmt.Errorf("API key is empty in secret %s key %s", opts.Spec.APIKeySecretRef.Name, opts.Spec.APIKeySecretRef.Key)
		}

		clientOpts.Credentials = sdkclient.NewAPIKeyStaticCredentials(apiKey)

		// API key authentication still requires TLS for the connection
		if clientOpts.ConnectionOptions.TLS == nil {
			clientOpts.ConnectionOptions.TLS = &tls.Config{}
		}
	}

	c, err := sdkclient.Dial(clientOpts)
	if err != nil {
		return nil, err
	}

	// Skip health check for API key authentication as it may require different permissions
	if opts.Spec.APIKeySecretRef != nil {
		cp.logger.Info("Skipping health check for API key authentication")
	} else {
		cp.logger.Info("Performing health check for non-API key authentication")
		if _, err := c.CheckHealth(ctx, &sdkclient.CheckHealthRequest{}); err != nil {
			panic(err)
		}
	}

	cp.mux.Lock()
	defer cp.mux.Unlock()

	var mutualTLSSecret string
	if opts.Spec.MutualTLSSecretRef != nil {
		mutualTLSSecret = opts.Spec.MutualTLSSecretRef.Name
	}
	var apiKeySecret string
	if opts.Spec.APIKeySecretRef != nil {
		apiKeySecret = opts.Spec.APIKeySecretRef.Name
	}
	key := ClientPoolKey{
		HostPort:        opts.Spec.HostPort,
		Namespace:       opts.TemporalNamespace,
		MutualTLSSecret: mutualTLSSecret,
		APIKeySecret:    apiKeySecret,
	}
	cp.clients[key] = ClientInfo{
		client:     c,
		tls:        clientOpts.ConnectionOptions.TLS,
		expiryTime: expiryTime,
	}

	return c, nil
}

func (cp *ClientPool) Close() {
	cp.mux.Lock()
	defer cp.mux.Unlock()

	for _, c := range cp.clients {
		c.client.Close()
	}

	cp.clients = make(map[ClientPoolKey]ClientInfo)
}

func calculateCertificateExpirationTime(certBytes []byte, bufferTime time.Duration) (time.Time, error) {
	if len(certBytes) == 0 {
		return time.Time{}, fmt.Errorf("no certificate bytes provided")
	}

	block, _ := pem.Decode(certBytes)
	if block == nil {
		return time.Time{}, fmt.Errorf("failed to decode PEM block")
	}

	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return time.Time{}, fmt.Errorf("failed to parse certificate: %v", err)
	}

	expiryTime := cert.NotAfter.Add(-bufferTime)
	return expiryTime, nil
}

func isCertificateExpired(expiryTime time.Time) (bool, error) {
	if time.Now().After(expiryTime) {
		return true, nil
	}
	return false, nil
}
