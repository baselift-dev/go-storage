package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/controlplane"
	"github.com/zhangjunzhao/go-storage/internal/jwks"
)

type nativeTenantWrite struct {
	AnonKey                          string
	DatabaseURL                      string
	DatabasePoolURL                  *string
	JWTSecret                        string
	ServiceKey                       string
	JWKS                             json.RawMessage
	FileSizeLimit                    int64
	DeleteObjectsLimit               *int
	MaxConnections                   *int
	FeatureImageTransformation       bool
	ImageTransformationMaxResolution *int
	FeaturePurgeCache                bool
	FeatureS3Protocol                bool
	FeatureIcebergCatalog            bool
	IcebergMaxNamespaces             int
	IcebergMaxTables                 int
	IcebergMaxCatalogs               int
	FeatureVectorBuckets             bool
	VectorMaxBuckets                 int
	VectorMaxIndexes                 int
	TracingMode                      string
	DisableEvents                    []string
}

func parseNativeTenantWrite(body map[string]any) (nativeTenantWrite, error) {
	result := nativeTenantWrite{
		FileSizeLimit:        52428800,
		FeatureS3Protocol:    true,
		IcebergMaxNamespaces: 10,
		IcebergMaxTables:     10,
		IcebergMaxCatalogs:   2,
		VectorMaxBuckets:     10,
		VectorMaxIndexes:     5,
		TracingMode:          "basic",
		JWKS:                 json.RawMessage("null"),
	}
	result.AnonKey, _ = body["anonKey"].(string)
	result.DatabaseURL, _ = body["databaseUrl"].(string)
	result.JWTSecret, _ = body["jwtSecret"].(string)
	result.ServiceKey, _ = body["serviceKey"].(string)
	if result.AnonKey == "" || result.DatabaseURL == "" || result.JWTSecret == "" || result.ServiceKey == "" {
		return nativeTenantWrite{}, errors.New("anonKey, databaseUrl, jwtSecret and serviceKey are required")
	}
	if value, exists := body["databasePoolUrl"]; exists && value != nil {
		text, ok := value.(string)
		if !ok || strings.TrimSpace(text) == "" {
			return nativeTenantWrite{}, errors.New("databasePoolUrl must be a non-empty string or null")
		}
		result.DatabasePoolURL = &text
	}
	var err error
	if value, exists := body["fileSizeLimit"]; exists {
		result.FileSizeLimit, err = requiredInt64(value, "fileSizeLimit", 1)
		if err != nil {
			return nativeTenantWrite{}, err
		}
	}
	if value, exists := body["deleteObjectsLimit"]; exists && value != nil {
		parsed, parseErr := requiredInt(value, "deleteObjectsLimit", 1)
		if parseErr != nil {
			return nativeTenantWrite{}, parseErr
		}
		result.DeleteObjectsLimit = &parsed
	}
	if value, exists := body["maxConnections"]; exists && value != nil {
		parsed, parseErr := requiredInt(value, "maxConnections", 1)
		if parseErr != nil {
			return nativeTenantWrite{}, parseErr
		}
		result.MaxConnections = &parsed
	}
	if value, exists := body["jwks"]; exists {
		encoded, marshalErr := json.Marshal(value)
		if marshalErr != nil {
			return nativeTenantWrite{}, marshalErr
		}
		if value != nil {
			var set struct {
				Keys []json.RawMessage `json:"keys"`
			}
			if unmarshalErr := json.Unmarshal(encoded, &set); unmarshalErr != nil {
				return nativeTenantWrite{}, errors.New("jwks must be an object")
			}
		}
		result.JWKS = encoded
	}
	if value, exists := body["tracingMode"]; exists {
		result.TracingMode, _ = value.(string)
		if result.TracingMode == "" {
			return nativeTenantWrite{}, errors.New("tracingMode must be a non-empty string")
		}
	}
	if value, exists := body["disableEvents"]; exists && value != nil {
		result.DisableEvents, err = stringArray(value, "disableEvents")
		if err != nil {
			return nativeTenantWrite{}, err
		}
	}
	features, _ := body["features"].(map[string]any)
	image, _ := features["imageTransformation"].(map[string]any)
	purge, _ := features["purgeCache"].(map[string]any)
	s3, _ := features["s3Protocol"].(map[string]any)
	iceberg, _ := features["icebergCatalog"].(map[string]any)
	vector, _ := features["vectorBuckets"].(map[string]any)
	result.FeatureImageTransformation = optionalBool(image, "enabled", false)
	result.FeaturePurgeCache = optionalBool(purge, "enabled", false)
	result.FeatureS3Protocol = optionalBool(s3, "enabled", true)
	result.FeatureIcebergCatalog = optionalBool(iceberg, "enabled", false)
	result.FeatureVectorBuckets = optionalBool(vector, "enabled", false)
	if result.ImageTransformationMaxResolution, err = optionalInt(image, "maxResolution", 1); err != nil {
		return nativeTenantWrite{}, err
	}
	if result.IcebergMaxNamespaces, err = optionalIntDefault(iceberg, "maxNamespaces", result.IcebergMaxNamespaces); err != nil {
		return nativeTenantWrite{}, err
	}
	if result.IcebergMaxTables, err = optionalIntDefault(iceberg, "maxTables", result.IcebergMaxTables); err != nil {
		return nativeTenantWrite{}, err
	}
	if result.IcebergMaxCatalogs, err = optionalIntDefault(iceberg, "maxCatalogs", result.IcebergMaxCatalogs); err != nil {
		return nativeTenantWrite{}, err
	}
	if result.VectorMaxBuckets, err = optionalIntDefault(vector, "maxBuckets", result.VectorMaxBuckets); err != nil {
		return nativeTenantWrite{}, err
	}
	if result.VectorMaxIndexes, err = optionalIntDefault(vector, "maxIndexes", result.VectorMaxIndexes); err != nil {
		return nativeTenantWrite{}, err
	}
	return result, nil
}

func (s *Server) writeNativeTenant(ctx context.Context, id string, body map[string]any, upsert bool) error {
	value, err := parseNativeTenantWrite(body)
	if err != nil {
		return err
	}
	encryptedAnon, err := auth.EncryptOpenSSL(value.AnonKey, s.config.EncryptionKey)
	if err != nil {
		return err
	}
	encryptedDatabase, err := auth.EncryptOpenSSL(value.DatabaseURL, s.config.EncryptionKey)
	if err != nil {
		return err
	}
	encryptedJWT, err := auth.EncryptOpenSSL(value.JWTSecret, s.config.EncryptionKey)
	if err != nil {
		return err
	}
	encryptedService, err := auth.EncryptOpenSSL(value.ServiceKey, s.config.EncryptionKey)
	if err != nil {
		return err
	}
	var encryptedPool *string
	if value.DatabasePoolURL != nil {
		encoded, encryptErr := auth.EncryptOpenSSL(*value.DatabasePoolURL, s.config.EncryptionKey)
		if encryptErr != nil {
			return encryptErr
		}
		encryptedPool = &encoded
	}
	return s.service.Database().Super(ctx, func(tx pgx.Tx) error {
		query := nativeTenantInsert
		if upsert {
			query += nativeTenantUpsert
		}
		_, err := tx.Exec(ctx, query,
			id, encryptedAnon, encryptedDatabase, encryptedPool, value.MaxConnections,
			encryptedJWT, value.JWKS, encryptedService, value.FileSizeLimit,
			value.DeleteObjectsLimit, value.FeatureS3Protocol, value.FeaturePurgeCache,
			value.FeatureImageTransformation, value.ImageTransformationMaxResolution,
			value.FeatureIcebergCatalog, value.IcebergMaxNamespaces, value.IcebergMaxTables,
			value.IcebergMaxCatalogs, value.FeatureVectorBuckets, value.VectorMaxBuckets,
			value.VectorMaxIndexes, value.TracingMode, value.DisableEvents,
		)
		if err != nil {
			return err
		}
		_, _, err = jwks.EnsureURLSigningKeyTxWithType(ctx, tx, id, s.config.EncryptionKey, s.config.URLSigningJWKType)
		return err
	})
}

const nativeTenantInsert = `
insert into public.tenants(
 id,anon_key,database_url,database_pool_url,max_connections,jwt_secret,jwks,
 service_key,file_size_limit,delete_objects_limit,feature_s3_protocol,
 feature_purge_cache,feature_image_transformation,image_transformation_max_resolution,
 feature_iceberg_catalog,feature_iceberg_catalog_max_namespaces,
 feature_iceberg_catalog_max_tables,feature_iceberg_catalog_max_catalogs,
 feature_vector_buckets,feature_vector_buckets_max_buckets,
 feature_vector_buckets_max_indexes,tracing_mode,disable_events
) values($1,$2,$3,$4,$5,$6,$7::jsonb,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23)`

const nativeTenantUpsert = ` on conflict(id) do update set
 anon_key=excluded.anon_key,database_url=excluded.database_url,
 database_pool_url=excluded.database_pool_url,max_connections=excluded.max_connections,
 jwt_secret=excluded.jwt_secret,jwks=excluded.jwks,service_key=excluded.service_key,
 file_size_limit=excluded.file_size_limit,delete_objects_limit=excluded.delete_objects_limit,
 feature_s3_protocol=excluded.feature_s3_protocol,feature_purge_cache=excluded.feature_purge_cache,
 feature_image_transformation=excluded.feature_image_transformation,
 image_transformation_max_resolution=excluded.image_transformation_max_resolution,
 feature_iceberg_catalog=excluded.feature_iceberg_catalog,
 feature_iceberg_catalog_max_namespaces=excluded.feature_iceberg_catalog_max_namespaces,
 feature_iceberg_catalog_max_tables=excluded.feature_iceberg_catalog_max_tables,
 feature_iceberg_catalog_max_catalogs=excluded.feature_iceberg_catalog_max_catalogs,
 feature_vector_buckets=excluded.feature_vector_buckets,
 feature_vector_buckets_max_buckets=excluded.feature_vector_buckets_max_buckets,
 feature_vector_buckets_max_indexes=excluded.feature_vector_buckets_max_indexes,
 tracing_mode=excluded.tracing_mode,disable_events=excluded.disable_events`

func (s *Server) patchNativeTenant(ctx context.Context, id string, body map[string]any) error {
	sets := make([]string, 0, len(body)+8)
	args := []any{id}
	add := func(column string, value any) {
		args = append(args, value)
		sets = append(sets, fmt.Sprintf("%s=$%d", column, len(args)))
	}
	for _, field := range []struct{ json, column string }{
		{"anonKey", "anon_key"}, {"databaseUrl", "database_url"},
		{"jwtSecret", "jwt_secret"}, {"serviceKey", "service_key"},
	} {
		if raw, exists := body[field.json]; exists {
			value, ok := raw.(string)
			if !ok || value == "" {
				return fmt.Errorf("%s must be a non-empty string", field.json)
			}
			encrypted, err := auth.EncryptOpenSSL(value, s.config.EncryptionKey)
			if err != nil {
				return err
			}
			add(field.column, encrypted)
		}
	}
	if value, exists := body["databasePoolUrl"]; exists {
		if value == nil {
			add("database_pool_url", nil)
		} else if text, ok := value.(string); ok && text != "" {
			encrypted, err := auth.EncryptOpenSSL(text, s.config.EncryptionKey)
			if err != nil {
				return err
			}
			add("database_pool_url", encrypted)
		} else {
			return errors.New("databasePoolUrl must be a non-empty string or null")
		}
	}
	for _, field := range []struct {
		json, column string
		minimum      int64
	}{
		{"fileSizeLimit", "file_size_limit", 1},
		{"deleteObjectsLimit", "delete_objects_limit", 1},
		{"maxConnections", "max_connections", 1},
	} {
		if value, exists := body[field.json]; exists {
			if value == nil && field.json == "deleteObjectsLimit" {
				add(field.column, nil)
				continue
			}
			parsed, err := requiredInt64(value, field.json, field.minimum)
			if err != nil {
				return err
			}
			add(field.column, parsed)
		}
	}
	if value, exists := body["jwks"]; exists {
		encoded, err := json.Marshal(value)
		if err != nil {
			return err
		}
		add("jwks", encoded)
	}
	if value, exists := body["tracingMode"]; exists {
		text, ok := value.(string)
		if !ok || text == "" {
			return errors.New("tracingMode must be a non-empty string")
		}
		add("tracing_mode", text)
	}
	if value, exists := body["disableEvents"]; exists {
		if value == nil {
			add("disable_events", nil)
		} else {
			values, err := stringArray(value, "disableEvents")
			if err != nil {
				return err
			}
			add("disable_events", values)
		}
	}
	features, _ := body["features"].(map[string]any)
	featureColumns := []struct {
		name, enabledColumn string
		limits              map[string]string
	}{
		{"imageTransformation", "feature_image_transformation", map[string]string{"maxResolution": "image_transformation_max_resolution"}},
		{"purgeCache", "feature_purge_cache", nil},
		{"s3Protocol", "feature_s3_protocol", nil},
		{"icebergCatalog", "feature_iceberg_catalog", map[string]string{"maxNamespaces": "feature_iceberg_catalog_max_namespaces", "maxTables": "feature_iceberg_catalog_max_tables", "maxCatalogs": "feature_iceberg_catalog_max_catalogs"}},
		{"vectorBuckets", "feature_vector_buckets", map[string]string{"maxBuckets": "feature_vector_buckets_max_buckets", "maxIndexes": "feature_vector_buckets_max_indexes"}},
	}
	for _, feature := range featureColumns {
		value, _ := features[feature.name].(map[string]any)
		if enabled, exists := value["enabled"]; exists {
			parsed, ok := enabled.(bool)
			if !ok {
				return fmt.Errorf("features.%s.enabled must be boolean", feature.name)
			}
			add(feature.enabledColumn, parsed)
		}
		for name, column := range feature.limits {
			if raw, exists := value[name]; exists {
				if raw == nil && feature.name == "imageTransformation" {
					add(column, nil)
					continue
				}
				parsed, err := requiredInt64(raw, "features."+feature.name+"."+name, 1)
				if err != nil {
					return err
				}
				add(column, parsed)
			}
		}
	}
	return s.service.Database().Super(ctx, func(tx pgx.Tx) error {
		if len(sets) == 0 {
			var exists bool
			if err := tx.QueryRow(ctx, "select exists(select 1 from public.tenants where id=$1)", id).Scan(&exists); err != nil {
				return err
			}
			if !exists {
				return pgx.ErrNoRows
			}
			return nil
		}
		tag, err := tx.Exec(ctx, "update public.tenants set "+strings.Join(sets, ",")+" where id=$1", args...)
		if err == nil && tag.RowsAffected() == 0 {
			return pgx.ErrNoRows
		}
		return err
	})
}

func nativeTenantResponse(
	tenant controlplane.Tenant,
	includeID, includeSensitive, icebergGloballyEnabled, vectorGloballyEnabled bool,
) map[string]any {
	result := map[string]any{
		"fileSizeLimit":      tenant.FileSizeLimit,
		"deleteObjectsLimit": tenant.DeleteObjectsLimit,
		"maxConnections":     tenant.MaxConnections,
		"migrationVersion":   tenant.MigrationsVersion,
		"migrationStatus":    tenant.MigrationsStatus,
		"tracingMode":        tenant.TracingMode,
		"disableEvents":      tenant.DisableEvents,
		"features": map[string]any{
			"imageTransformation": map[string]any{"enabled": tenant.FeatureImageTransformation, "maxResolution": tenant.ImageTransformationMaxResolution},
			"purgeCache":          map[string]any{"enabled": tenant.FeaturePurgeCache},
			"s3Protocol":          map[string]any{"enabled": tenant.FeatureS3Protocol},
			"icebergCatalog": map[string]any{
				"enabled": icebergGloballyEnabled || tenant.FeatureIcebergCatalog, "maxNamespaces": tenant.IcebergMaxNamespaces,
				"maxTables": tenant.IcebergMaxTables, "maxCatalogs": tenant.IcebergMaxCatalogs,
			},
			"vectorBuckets": map[string]any{
				"enabled": vectorGloballyEnabled || tenant.FeatureVectorBuckets, "maxBuckets": tenant.VectorMaxBuckets, "maxIndexes": tenant.VectorMaxIndexes,
			},
		},
	}
	if includeID {
		result["id"] = tenant.ID
	}
	if includeSensitive {
		result["databaseUrl"] = tenant.DatabaseURL
		result["databasePoolUrl"] = tenant.DatabasePoolURL
		result["jwtSecret"] = tenant.JWTSecret
		result["anonKey"] = tenant.AnonKey
		result["serviceKey"] = tenant.ServiceKey
		if len(tenant.JWKS) != 0 && string(tenant.JWKS) != "null" {
			var value any
			if json.Unmarshal(tenant.JWKS, &value) == nil {
				result["jwks"] = value
			}
		} else {
			result["jwks"] = nil
		}
	}
	return result
}

func requiredInt(value any, name string, minimum int64) (int, error) {
	parsed, err := requiredInt64(value, name, minimum)
	return int(parsed), err
}

func requiredInt64(value any, name string, minimum int64) (int64, error) {
	var parsed int64
	switch current := value.(type) {
	case float64:
		parsed = int64(current)
		if float64(parsed) != current {
			return 0, fmt.Errorf("%s must be an integer", name)
		}
	case int:
		parsed = int64(current)
	case int64:
		parsed = current
	case json.Number:
		var err error
		parsed, err = current.Int64()
		if err != nil {
			return 0, fmt.Errorf("%s must be an integer", name)
		}
	default:
		return 0, fmt.Errorf("%s must be an integer", name)
	}
	if parsed < minimum {
		return 0, fmt.Errorf("%s must be at least %d", name, minimum)
	}
	return parsed, nil
}

func optionalInt(values map[string]any, name string, minimum int64) (*int, error) {
	value, exists := values[name]
	if !exists || value == nil {
		return nil, nil
	}
	parsed, err := requiredInt(value, name, minimum)
	return &parsed, err
}

func optionalIntDefault(values map[string]any, name string, fallback int) (int, error) {
	value, exists := values[name]
	if !exists {
		return fallback, nil
	}
	return requiredInt(value, name, 0)
}

func optionalBool(values map[string]any, name string, fallback bool) bool {
	value, ok := values[name].(bool)
	if !ok {
		return fallback
	}
	return value
}

func stringArray(value any, name string) ([]string, error) {
	items, ok := value.([]any)
	if !ok {
		if direct, ok := value.([]string); ok {
			return direct, nil
		}
		return nil, fmt.Errorf("%s must be an array of strings", name)
	}
	result := make([]string, 0, len(items))
	for _, item := range items {
		text, ok := item.(string)
		if !ok {
			return nil, fmt.Errorf("%s must be an array of strings", name)
		}
		result = append(result, text)
	}
	return result, nil
}
