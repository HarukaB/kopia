package server_test

import (
	"bytes"
	"crypto/rand"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/internal/apiclient"
	"github.com/kopia/kopia/internal/repotesting"
	"github.com/kopia/kopia/internal/servertesting"
)

func TestObjectGet_multiChunkObject(t *testing.T) {
	ctx, env := repotesting.NewEnvironment(t, repotesting.FormatNotImportant)

	// large enough to be split into many chunks, so that it is read using readahead
	data := make([]byte, 50<<20)
	_, err := rand.Read(data)
	require.NoError(t, err)

	oid := mustWriteObject(ctx, t, env.RepositoryWriter, data)
	require.NoError(t, env.RepositoryWriter.Flush(ctx))

	_, isIndirect := oid.IndexObjectID()
	require.True(t, isIndirect)

	si := servertesting.StartServer(t, env, true)

	cli, err := apiclient.NewKopiaAPIClient(apiclient.Options{
		BaseURL:                             si.BaseURL,
		TrustedServerCertificateFingerprint: si.TrustedServerCertificateFingerprint,
		Username:                            servertesting.TestUIUsername,
		Password:                            servertesting.TestUIPassword,
	})
	require.NoError(t, err)

	var got []byte

	require.NoError(t, cli.Get(ctx, "objects/"+oid.String(), nil, &got))
	require.True(t, bytes.Equal(data, got), "downloaded object does not match")
}
