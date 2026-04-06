package service

import (
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

func (s *GigService) generateMediaToken() (string, error) {
	secret := strings.TrimSpace(s.cfg.Service.MediaAuthSecret)
	if secret == "" {
		return "", fmt.Errorf("MEDIA_CDN_AUTH_SECRET not configured")
	}
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"exp": time.Now().Add(6 * time.Hour).Unix(),
		"iat": time.Now().Unix(),
	})
	return token.SignedString([]byte(secret))
}

func (s *GigService) GenerateMediaToken() (string, error) {
	return s.generateMediaToken()
}

func (s *GigService) getCDNURL(s3Key string, token string) string {
	domain := strings.TrimSpace(s.cfg.Service.MediaCDNDomain)
	if domain == "" {
		return ""
	}
	if !strings.HasPrefix(domain, "http") {
		domain = "https://" + domain
	}
	key := strings.TrimPrefix(s3Key, "/")
	fullURL := fmt.Sprintf("%s/%s", strings.TrimRight(domain, "/"), key)
	if token == "" {
		return fullURL
	}
	u, err := url.Parse(fullURL)
	if err != nil {
		return fullURL
	}
	q := u.Query()
	q.Set("token", token)
	u.RawQuery = q.Encode()
	return u.String()
}
