package db

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	dynamoconfig "github.com/daangn/dynamoutil/pkg/config"
	"github.com/rs/zerolog/log"
)

// DynamoDBConfig represents required parameters to open
// a remote session with dynamodb table.
type DynamoDBConfig struct {
	Region    string
	TableName string

	// Endpoint required for local.
	Endpoint string
}

// SyncDynamoDBConfig includes origin and target dynamodb configs
type SyncDynamoDBConfig struct {
	Origin *DynamoDBConfig
	Target *DynamoDBConfig
}

func batchWrite(ctx context.Context, db *dynamodb.Client, r map[string][]types.WriteRequest) {
	o, err := db.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{
		RequestItems: r,
	})
	if err != nil {
		log.Fatal().Err(err).Interface("items", r).Msg("Failed to batch write items")
	}

	for _, v := range o.UnprocessedItems {
		if len(v) > 0 {
			batchWrite(ctx, db, o.UnprocessedItems)
		}
	}
}

// CreateClient creates a new DynamoDB client with the given configuration
func CreateClient(cfg *dynamoconfig.DynamoDBConfig) (*dynamodb.Client, error) {
	return new(cfg)
}

func new(cfg *dynamoconfig.DynamoDBConfig) (*dynamodb.Client, error) {
	ctx := context.TODO()

	var opts []func(*config.LoadOptions) error
	opts = append(opts, config.WithRegion(cfg.Region))

	// For DynamoDB Local or when static credentials are provided,
	// use them directly instead of the default credential chain
	if cfg.AccessKeyID != "" && cfg.SecretAccessKey != "" {
		opts = append(opts, config.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(
				cfg.AccessKeyID,
				cfg.SecretAccessKey,
				"",
			),
		))
	}

	awsCfg, err := config.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return nil, err
	}

	var clientOpts []func(*dynamodb.Options)
	if cfg.Endpoint != "" {
		// For DynamoDB Local, we need to use a custom endpoint resolver
		// that sets both the URL and SigningRegion
		customResolver := dynamodb.EndpointResolverFunc(func(region string, options dynamodb.EndpointResolverOptions) (aws.Endpoint, error) {
			return aws.Endpoint{
				URL:           cfg.Endpoint,
				SigningRegion: cfg.Region,
			}, nil
		})
		clientOpts = append(clientOpts, dynamodb.WithEndpointResolver(customResolver))

		// Also set credentials directly on the client if provided
		if cfg.AccessKeyID != "" && cfg.SecretAccessKey != "" {
			clientOpts = append(clientOpts, func(o *dynamodb.Options) {
				o.Credentials = credentials.NewStaticCredentialsProvider(
					cfg.AccessKeyID,
					cfg.SecretAccessKey,
					"",
				)
			})
		}
	}

	return dynamodb.NewFromConfig(awsCfg, clientOpts...), nil
}
