package server

import "github.com/zhangjunzhao/go-storage/internal/auth"

func (s *Server) parseBearer(header string) (auth.Claims, error) {
	return auth.ParseBearerWithJWKS(
		header,
		s.config.JWTSecret,
		s.config.JWTAlgorithm,
		s.config.TenantJWKS,
	)
}
