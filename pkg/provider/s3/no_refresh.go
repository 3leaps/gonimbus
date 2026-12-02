package s3

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials/ssocreds"
	"github.com/aws/aws-sdk-go-v2/service/ssooidc"

	"github.com/3leaps/gonimbus/pkg/provider"
)

// refusingTokenClient stands in for the SSO OIDC client. The SDK calls it only
// to refresh a cached SSO token that has expired; it refuses without any
// network call, so the token cache is never rewritten.
type refusingTokenClient struct{}

func (refusingTokenClient) CreateToken(context.Context, *ssooidc.CreateTokenInput, ...func(*ssooidc.Options)) (*ssooidc.CreateTokenOutput, error) {
	return nil, provider.ErrCredentialsRefreshDisabled
}

// NoCredentialRefreshLoadOption returns an AWS config load option that refuses
// to refresh an expired cached SSO token. It is what Config.NoCredentialRefresh
// applies; callers that load their own AWS config can apply the same policy.
func NoCredentialRefreshLoadOption() func(*config.LoadOptions) error {
	return config.WithSSOTokenProviderOptions(func(o *ssocreds.SSOTokenProviderOptions) {
		o.Client = refusingTokenClient{}
	})
}
