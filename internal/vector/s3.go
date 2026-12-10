package vector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3vectors"
	"github.com/aws/aws-sdk-go-v2/service/s3vectors/document"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3vectors/types"
	"github.com/aws/smithy-go"
)

// S3Store is the physical S3 Vectors boundary. The Service keeps logical
// buckets, indexes and quotas in PostgreSQL and delegates only physical index
// and vector operations through this interface, as native Storage does.
type S3Store interface {
	CreateIndex(context.Context, string, string, Index) error
	DeleteIndex(context.Context, string, string) error
	Put(context.Context, string, string, []Item) error
	List(context.Context, string, string, string, int, int, int, bool, bool) ([]Item, string, error)
	Get(context.Context, string, string, []string, bool, bool) ([]Item, error)
	Delete(context.Context, string, string, []string) error
	Query(context.Context, string, string, []float64, map[string]any, int, bool, bool) ([]Item, string, error)
}

// S3ProviderError retains the native public error class for SDK failures that
// are not represented by the logical ConflictError/NotFoundError types.
type S3ProviderError struct {
	StatusCode int
	Code       string
	Message    string
	Cause      error
}

func (e *S3ProviderError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return "S3 Vectors request failed"
}

func (e *S3ProviderError) Unwrap() error { return e.Cause }

func (e *S3ProviderError) Is(target error) bool {
	switch target {
	case ErrInvalid:
		return e.Code == "InvalidParameter"
	case ErrAccessDenied:
		return e.Code == "AccessDenied"
	case ErrProviderFailure:
		return e.StatusCode >= 500 || e.Code == "InternalError" || e.Code == "NoAvailableShard"
	default:
		return false
	}
}

type AWSStoreConfig struct {
	Region          string
	Endpoint        string
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string
}

type s3VectorsAPI interface {
	CreateIndex(context.Context, *s3vectors.CreateIndexInput, ...func(*s3vectors.Options)) (*s3vectors.CreateIndexOutput, error)
	DeleteIndex(context.Context, *s3vectors.DeleteIndexInput, ...func(*s3vectors.Options)) (*s3vectors.DeleteIndexOutput, error)
	PutVectors(context.Context, *s3vectors.PutVectorsInput, ...func(*s3vectors.Options)) (*s3vectors.PutVectorsOutput, error)
	ListVectors(context.Context, *s3vectors.ListVectorsInput, ...func(*s3vectors.Options)) (*s3vectors.ListVectorsOutput, error)
	GetVectors(context.Context, *s3vectors.GetVectorsInput, ...func(*s3vectors.Options)) (*s3vectors.GetVectorsOutput, error)
	DeleteVectors(context.Context, *s3vectors.DeleteVectorsInput, ...func(*s3vectors.Options)) (*s3vectors.DeleteVectorsOutput, error)
	QueryVectors(context.Context, *s3vectors.QueryVectorsInput, ...func(*s3vectors.Options)) (*s3vectors.QueryVectorsOutput, error)
}

type awsS3Store struct{ client s3VectorsAPI }

func newAWSS3Store(ctx context.Context, cfg AWSStoreConfig) (S3Store, error) {
	region := strings.TrimSpace(cfg.Region)
	if region == "" {
		region = "us-east-1"
	}
	loadOptions := []func(*awsconfig.LoadOptions) error{awsconfig.WithRegion(region)}
	hasAccessKey := strings.TrimSpace(cfg.AccessKeyID) != ""
	hasSecretKey := strings.TrimSpace(cfg.SecretAccessKey) != ""
	if hasAccessKey != hasSecretKey {
		return nil, errors.New("AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY must be configured together for S3 Vectors")
	}
	if strings.TrimSpace(cfg.SessionToken) != "" && !hasAccessKey {
		return nil, errors.New("AWS_SESSION_TOKEN requires AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY for S3 Vectors")
	}
	if hasAccessKey {
		loadOptions = append(loadOptions, awsconfig.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(cfg.AccessKeyID, cfg.SecretAccessKey, cfg.SessionToken),
		))
	}
	awsConfig, err := awsconfig.LoadDefaultConfig(ctx, loadOptions...)
	if err != nil {
		return nil, fmt.Errorf("load AWS configuration for S3 Vectors: %w", err)
	}
	client := s3vectors.NewFromConfig(awsConfig, func(options *s3vectors.Options) {
		if endpoint := strings.TrimSpace(cfg.Endpoint); endpoint != "" {
			options.BaseEndpoint = aws.String(strings.TrimRight(endpoint, "/"))
		}
	})
	return &awsS3Store{client: client}, nil
}

func (s *Service) s3Target(index string) (string, string, error) {
	if err := s.checkS3Configuration(); err != nil {
		return "", "", err
	}
	return strings.TrimSpace(s.s3Buckets[0]), s.tenantID + "-" + index, nil
}

func (s *awsS3Store) CreateIndex(ctx context.Context, bucket, name string, index Index) error {
	dimension := int32(index.Dimension)
	input := &s3vectors.CreateIndexInput{
		VectorBucketName: aws.String(bucket),
		IndexName:        aws.String(name),
		DataType:         s3types.DataType(index.DataType),
		Dimension:        &dimension,
		DistanceMetric:   s3types.DistanceMetric(index.DistanceMetric),
	}
	if len(index.NonFilterable) > 0 {
		input.MetadataConfiguration = &s3types.MetadataConfiguration{
			NonFilterableMetadataKeys: append([]string(nil), index.NonFilterable...),
		}
	}
	_, err := s.client.CreateIndex(ctx, input)
	return mapS3Error(err, "vector-index", name)
}

func (s *awsS3Store) DeleteIndex(ctx context.Context, bucket, name string) error {
	_, err := s.client.DeleteIndex(ctx, &s3vectors.DeleteIndexInput{
		VectorBucketName: aws.String(bucket),
		IndexName:        aws.String(name),
	})
	return mapS3Error(err, "vector-index", name)
}

func (s *awsS3Store) Put(ctx context.Context, bucket, name string, items []Item) error {
	vectors := make([]s3types.PutInputVector, len(items))
	for i, item := range items {
		data, err := float32Vector(item.Data)
		if err != nil {
			return err
		}
		metadata, err := encodeS3Document(item.Metadata)
		if err != nil {
			return err
		}
		vectors[i] = s3types.PutInputVector{
			Key:      aws.String(item.Key),
			Data:     &s3types.VectorDataMemberFloat32{Value: data},
			Metadata: metadata,
		}
	}
	_, err := s.client.PutVectors(ctx, &s3vectors.PutVectorsInput{
		VectorBucketName: aws.String(bucket),
		IndexName:        aws.String(name),
		Vectors:          vectors,
	})
	return mapS3Error(err, "vector", name)
}

func (s *awsS3Store) List(ctx context.Context, bucket, name, token string, limit, segmentCount, segmentIndex int, includeData, includeMetadata bool) ([]Item, string, error) {
	maxResults := int32(limit)
	input := &s3vectors.ListVectorsInput{
		VectorBucketName: aws.String(bucket),
		IndexName:        aws.String(name),
		MaxResults:       &maxResults,
		ReturnData:       includeData,
		ReturnMetadata:   includeMetadata,
	}
	if token != "" {
		input.NextToken = aws.String(token)
	}
	if segmentCount > 0 {
		count := int32(segmentCount)
		input.SegmentCount = &count
		input.SegmentIndex = int32(segmentIndex)
	}
	output, err := s.client.ListVectors(ctx, input)
	if err != nil {
		return nil, "", mapS3Error(err, "vector-index", name)
	}
	items := make([]Item, 0, len(output.Vectors))
	for _, vector := range output.Vectors {
		item, err := decodeS3Item(vector.Key, vector.Data, vector.Metadata, includeData, includeMetadata)
		if err != nil {
			return nil, "", err
		}
		items = append(items, item)
	}
	return items, aws.ToString(output.NextToken), nil
}

func (s *awsS3Store) Get(ctx context.Context, bucket, name string, keys []string, includeData, includeMetadata bool) ([]Item, error) {
	output, err := s.client.GetVectors(ctx, &s3vectors.GetVectorsInput{
		VectorBucketName: aws.String(bucket),
		IndexName:        aws.String(name),
		Keys:             append([]string(nil), keys...),
		ReturnData:       includeData,
		ReturnMetadata:   includeMetadata,
	})
	if err != nil {
		return nil, mapS3Error(err, "vector", name)
	}
	items := make([]Item, 0, len(output.Vectors))
	for _, vector := range output.Vectors {
		item, err := decodeS3Item(vector.Key, vector.Data, vector.Metadata, includeData, includeMetadata)
		if err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, nil
}

func (s *awsS3Store) Delete(ctx context.Context, bucket, name string, keys []string) error {
	_, err := s.client.DeleteVectors(ctx, &s3vectors.DeleteVectorsInput{
		VectorBucketName: aws.String(bucket),
		IndexName:        aws.String(name),
		Keys:             append([]string(nil), keys...),
	})
	return mapS3Error(err, "vector", name)
}

func (s *awsS3Store) Query(ctx context.Context, bucket, name string, query []float64, filter map[string]any, topK int, includeMetadata, includeDistance bool) ([]Item, string, error) {
	data, err := float32Vector(query)
	if err != nil {
		return nil, "", err
	}
	input := &s3vectors.QueryVectorsInput{
		VectorBucketName: aws.String(bucket),
		IndexName:        aws.String(name),
		QueryVector:      &s3types.VectorDataMemberFloat32{Value: data},
		TopK:             aws.Int32(int32(topK)),
		ReturnMetadata:   includeMetadata,
		ReturnDistance:   includeDistance,
	}
	if filter != nil {
		input.Filter, err = encodeS3Document(filter)
		if err != nil {
			return nil, "", err
		}
	}
	output, err := s.client.QueryVectors(ctx, input)
	if err != nil {
		return nil, "", mapS3Error(err, "vector-index", name)
	}
	items := make([]Item, 0, len(output.Vectors))
	for _, vector := range output.Vectors {
		if vector.Key == nil {
			return nil, "", s3ProtocolError("QueryVectors response is missing vector key", nil)
		}
		item := Item{Key: *vector.Key}
		if includeDistance && vector.Distance != nil {
			distance := float64(*vector.Distance)
			item.Distance = &distance
		}
		if includeMetadata && vector.Metadata != nil {
			item.Metadata, err = decodeS3Document(vector.Metadata)
			if err != nil {
				return nil, "", s3ProtocolError("QueryVectors returned invalid metadata", err)
			}
		}
		items = append(items, item)
	}
	return items, string(output.DistanceMetric), nil
}

func float32Vector(values []float64) ([]float32, error) {
	result := make([]float32, len(values))
	for i, value := range values {
		converted := float32(value)
		if math.IsNaN(float64(converted)) || math.IsInf(float64(converted), 0) {
			return nil, fmt.Errorf("%w: vector value %d cannot be represented as float32", ErrInvalid, i)
		}
		result[i] = converted
	}
	return result, nil
}

func encodeS3Document(value any) (document.Interface, error) {
	if value == nil {
		return nil, nil
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid S3 Vectors document", ErrInvalid)
	}
	decoder := json.NewDecoder(strings.NewReader(string(encoded)))
	decoder.UseNumber()
	var normalized any
	if err := decoder.Decode(&normalized); err != nil {
		return nil, fmt.Errorf("%w: invalid S3 Vectors document", ErrInvalid)
	}
	normalized, err = normalizeS3Numbers(normalized)
	if err != nil {
		return nil, err
	}
	return document.NewLazyDocument(normalized), nil
}

func normalizeS3Numbers(value any) (any, error) {
	switch typed := value.(type) {
	case json.Number:
		parsed, err := typed.Float64()
		if err != nil || math.IsNaN(parsed) || math.IsInf(parsed, 0) {
			return nil, fmt.Errorf("%w: document contains a non-finite number", ErrInvalid)
		}
		return parsed, nil
	case []any:
		for i := range typed {
			normalized, err := normalizeS3Numbers(typed[i])
			if err != nil {
				return nil, err
			}
			typed[i] = normalized
		}
		return typed, nil
	case map[string]any:
		for key := range typed {
			normalized, err := normalizeS3Numbers(typed[key])
			if err != nil {
				return nil, err
			}
			typed[key] = normalized
		}
		return typed, nil
	default:
		return typed, nil
	}
}

func decodeS3Item(key *string, data s3types.VectorData, metadata document.Interface, includeData, includeMetadata bool) (Item, error) {
	if key == nil {
		return Item{}, s3ProtocolError("S3 Vectors response is missing vector key", nil)
	}
	item := Item{Key: *key}
	if includeData {
		member, ok := data.(*s3types.VectorDataMemberFloat32)
		if !ok {
			return Item{}, s3ProtocolError("S3 Vectors response contains unsupported vector data", nil)
		}
		item.Data = make([]float64, len(member.Value))
		for i, value := range member.Value {
			item.Data[i] = float64(value)
		}
	}
	if includeMetadata && metadata != nil {
		decoded, err := decodeS3Document(metadata)
		if err != nil {
			return Item{}, s3ProtocolError("S3 Vectors response contains invalid metadata", err)
		}
		item.Metadata = decoded
	}
	return item, nil
}

func decodeS3Document(value document.Interface) (map[string]any, error) {
	var output map[string]any
	if err := value.UnmarshalSmithyDocument(&output); err != nil {
		return nil, err
	}
	return output, nil
}

func mapS3Error(err error, resource, name string) error {
	if err == nil {
		return nil
	}
	var conflict *s3types.ConflictException
	if errors.As(err, &conflict) {
		return &ConflictError{Resource: resource, Name: name}
	}
	var denied *s3types.AccessDeniedException
	if errors.As(err, &denied) {
		return &S3ProviderError{
			StatusCode: 403,
			Code:       "AccessDenied",
			Message:    "Access denied to S3 Vector service. Please check your permissions.",
			Cause:      err,
		}
	}
	var missing *s3types.NotFoundException
	if errors.As(err, &missing) {
		missingName := strings.TrimSpace(missing.ErrorMessage())
		if missingName == "" {
			missingName = name
		}
		return &NotFoundError{Name: missingName}
	}
	var invalid *s3types.ValidationException
	if errors.As(err, &invalid) {
		message := strings.TrimSpace(invalid.ErrorMessage())
		if message == "" {
			message = "Invalid S3 Vectors parameter"
		}
		return &S3ProviderError{StatusCode: 400, Code: "InvalidParameter", Message: message, Cause: err}
	}
	// Some compatible endpoints return a valid Smithy error code without the
	// exact modeled response headers required for the generated concrete type.
	// Preserve the same public contract for those responses while still using
	// the official SDK transport and signer.
	var apiError smithy.APIError
	if errors.As(err, &apiError) {
		message := strings.TrimSpace(apiError.ErrorMessage())
		switch strings.TrimSpace(apiError.ErrorCode()) {
		case "ConflictException":
			return &ConflictError{Resource: resource, Name: name}
		case "AccessDeniedException":
			return &S3ProviderError{
				StatusCode: 403,
				Code:       "AccessDenied",
				Message:    "Access denied to S3 Vector service. Please check your permissions.",
				Cause:      err,
			}
		case "NotFoundException":
			if message == "" {
				message = name
			}
			return &NotFoundError{Name: message}
		case "ValidationException":
			if message == "" {
				message = "Invalid S3 Vectors parameter"
			}
			return &S3ProviderError{StatusCode: 400, Code: "InvalidParameter", Message: message, Cause: err}
		}
	}
	return s3ProtocolError("S3 Vectors request failed", err)
}

func s3ProtocolError(message string, cause error) error {
	return &S3ProviderError{StatusCode: 500, Code: "InternalError", Message: message, Cause: cause}
}
