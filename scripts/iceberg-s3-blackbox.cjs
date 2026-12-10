#!/usr/bin/env node
'use strict'

// Differential black-box probe for Storage's Iceberg REST facade and its
// pass-through S3 data plane. Run the same script against native Storage and
// go-storage; credentials are supplied only through environment variables.

const { createHmac, randomBytes } = require('node:crypto')
const {
  AbortMultipartUploadCommand,
  CompleteMultipartUploadCommand,
  CopyObjectCommand,
  CreateMultipartUploadCommand,
  DeleteObjectCommand,
  DeleteObjectTaggingCommand,
  GetObjectCommand,
  GetObjectTaggingCommand,
  HeadObjectCommand,
  PutObjectCommand,
  PutObjectTaggingCommand,
  S3Client,
  UploadPartCommand,
  UploadPartCopyCommand,
} = require('@aws-sdk/client-s3')

const baseURL = required('STORAGE_BASE_URL').replace(/\/+$/, '')
const jwtSecret = required('STORAGE_JWT_SECRET')
const accessKeyId = required('S3_ACCESS_KEY_ID')
const secretAccessKey = required('S3_SECRET_ACCESS_KEY')
const region = process.env.S3_REGION || 'us-east-1'
const requireExtendedS3 = process.env.ICEBERG_REQUIRE_EXTENDED_S3 === 'true'
const requireCatalogCleanup = process.env.ICEBERG_REQUIRE_CATALOG_CLEANUP === 'true' || requireExtendedS3
const suffix = randomBytes(6).toString('hex')
const catalog = `icebb-${suffix}`
const namespace = `ns${suffix}`
const table = `tbl${suffix}`
const token = serviceToken(jwtSecret)

const s3 = new S3Client({
  endpoint: `${baseURL}/s3`,
  forcePathStyle: true,
  region,
  credentials: { accessKeyId, secretAccessKey },
})

const result = {
  target: baseURL,
  catalog,
  rest: {},
  s3: {},
}

main().then(
  () => process.stdout.write(`${JSON.stringify(result, null, 2)}\n`),
  (error) => {
    process.stderr.write(`${error.stack || error}\n`)
    process.stderr.write(`${JSON.stringify(result, null, 2)}\n`)
    process.exitCode = 1
  }
)

async function main() {
  let catalogCreated = false
  let probeCompleted = false
  let tableCreated = false
  let namespaceCreated = false
  let multipart
  let bucket
  let prefix
  try {
    const createdCatalog = await rest('POST', '/iceberg/bucket', { name: catalog }, [200])
    catalogCreated = true
    result.rest.catalogId = createdCatalog.id

    await rest('POST', `/iceberg/v1/${catalog}/namespaces`, {
      namespace,
      properties: { probe: 'iceberg-s3-blackbox' },
    }, [200])
    namespaceCreated = true

    const createdTable = await rest(
      'POST',
      `/iceberg/v1/${catalog}/namespaces/${namespace}/tables`,
      createTablePayload(table),
      [200]
    )
    tableCreated = true
    const location = createdTable?.metadata?.location
    if (typeof location !== 'string' || !location.startsWith('s3://')) {
      throw new Error(`table response has no S3 data location: ${JSON.stringify(createdTable)}`)
    }
    const parsed = new URL(location)
    bucket = parsed.hostname
    prefix = parsed.pathname.replace(/^\/+|\/+$/g, '')
    if (!bucket || prefix.split('/').length < 2) {
      throw new Error(`unexpected table data location: ${location}`)
    }
    result.rest.tableLocation = location

    const objectKey = `${prefix}/data/probe.txt`
    const payload = Buffer.from('iceberg-blackbox')
    const put = await s3.send(new PutObjectCommand({
      Bucket: bucket,
      Key: objectKey,
      Body: payload,
      ContentType: 'text/plain',
      CacheControl: 'max-age=60',
      Metadata: { origin: 'source' },
      Tagging: 'purpose=source&scope=iceberg',
    }))
    result.s3.put = put.$metadata.httpStatusCode

    const head = await s3.send(new HeadObjectCommand({ Bucket: bucket, Key: objectKey }))
    result.s3.head = { status: head.$metadata.httpStatusCode, size: head.ContentLength }
    assert(head.ContentLength === payload.length, 'HEAD size differs from uploaded payload')
    assert(head.ContentType === 'text/plain', `HEAD content type differs: ${head.ContentType}`)
    assert(head.CacheControl === 'max-age=60', `HEAD cache control differs: ${head.CacheControl}`)
    assert(head.Metadata?.origin === 'source', `HEAD user metadata differs: ${JSON.stringify(head.Metadata)}`)

    result.s3.tagging = await optionalS3(async () => {
      const initial = await s3.send(new GetObjectTaggingCommand({ Bucket: bucket, Key: objectKey }))
      assert(tagMap(initial.TagSet).purpose === 'source', 'PutObject x-amz-tagging was not preserved')
      await s3.send(new PutObjectTaggingCommand({
        Bucket: bucket,
        Key: objectKey,
        Tagging: { TagSet: [{ Key: 'purpose', Value: 'updated' }, { Key: 'empty', Value: '' }] },
      }))
      const updated = await s3.send(new GetObjectTaggingCommand({ Bucket: bucket, Key: objectKey }))
      assert(tagMap(updated.TagSet).purpose === 'updated', 'PutObjectTagging value differs')
      await s3.send(new DeleteObjectTaggingCommand({ Bucket: bucket, Key: objectKey }))
      const deleted = await s3.send(new GetObjectTaggingCommand({ Bucket: bucket, Key: objectKey }))
      assert((deleted.TagSet || []).length === 0, 'DeleteObjectTagging did not clear tags')
      // Restore source tags so COPY tagging semantics are exercised below.
      await s3.send(new PutObjectTaggingCommand({
        Bucket: bucket,
        Key: objectKey,
        Tagging: { TagSet: [{ Key: 'purpose', Value: 'source' }, { Key: 'scope', Value: 'iceberg' }] },
      }))
      return { get: initial.$metadata.httpStatusCode, put: updated.$metadata.httpStatusCode, delete: true }
    })

    const ranged = await s3.send(new GetObjectCommand({ Bucket: bucket, Key: objectKey, Range: 'bytes=0-6' }))
    const rangedBody = await ranged.Body.transformToString()
    result.s3.range = { status: ranged.$metadata.httpStatusCode, body: rangedBody }
    assert(rangedBody === 'iceberg', 'range body differs')

    const multipartKey = `${prefix}/data/multipart.txt`
    const created = await s3.send(new CreateMultipartUploadCommand({
      Bucket: bucket,
      Key: multipartKey,
      Tagging: 'purpose=multipart&scope=iceberg',
    }))
    multipart = { key: multipartKey, id: created.UploadId }
    const part = await s3.send(new UploadPartCommand({
      Bucket: bucket,
      Key: multipartKey,
      UploadId: multipart.id,
      PartNumber: 1,
      Body: Buffer.from('multipart-probe'),
    }))
    await s3.send(new CompleteMultipartUploadCommand({
      Bucket: bucket,
      Key: multipartKey,
      UploadId: multipart.id,
      MultipartUpload: { Parts: [{ PartNumber: 1, ETag: part.ETag }] },
    }))
    multipart = undefined
    const completed = await s3.send(new GetObjectCommand({ Bucket: bucket, Key: multipartKey }))
    result.s3.multipart = await completed.Body.transformToString()
    assert(result.s3.multipart === 'multipart-probe', 'multipart body differs')
    result.s3.multipartTagging = await optionalS3(async () => {
      const completedTags = await s3.send(new GetObjectTaggingCommand({ Bucket: bucket, Key: multipartKey }))
      assert(tagMap(completedTags.TagSet).purpose === 'multipart', 'multipart initiation purpose tag was not preserved')
      assert(tagMap(completedTags.TagSet).scope === 'iceberg', 'multipart initiation scope tag was not preserved')
      return { status: completedTags.$metadata.httpStatusCode, preserved: true }
    })

    result.s3.copyObject = await optionalS3(async () => {
      const key = `${prefix}/data/copied.txt`
      const replacedKey = `${prefix}/data/copied-replaced.txt`
      const response = await s3.send(new CopyObjectCommand({
        Bucket: bucket,
        Key: key,
        CopySource: `${bucket}/${objectKey}`,
		CopySourceIfMatch: head.ETag,
		// S3 specifies that a true If-Match takes precedence over a false
		// If-Unmodified-Since for copy operations.
		CopySourceIfUnmodifiedSince: new Date(0),
      }))
      const copiedHead = await s3.send(new HeadObjectCommand({ Bucket: bucket, Key: key }))
      const copiedTags = await s3.send(new GetObjectTaggingCommand({ Bucket: bucket, Key: key }))
      assert(copiedHead.ContentType === 'text/plain', 'CopyObject did not preserve Content-Type')
      assert(copiedHead.CacheControl === 'max-age=60', 'CopyObject did not preserve Cache-Control')
      assert(copiedHead.Metadata?.origin === 'source', 'CopyObject did not preserve user metadata')
      assert(tagMap(copiedTags.TagSet).scope === 'iceberg', 'CopyObject did not preserve object tags')

	  try {
		await s3.send(new CopyObjectCommand({
		  Bucket: bucket,
		  Key: `${prefix}/data/stale-copy.txt`,
		  CopySource: `${bucket}/${objectKey}`,
		  CopySourceIfMatch: '"definitely-stale"',
		}))
		throw new Error('CopyObject with a stale source ETag unexpectedly succeeded')
	  } catch (error) {
		assert(error?.$metadata?.httpStatusCode === 412, `CopyObject stale ETag status differs: ${error?.$metadata?.httpStatusCode}`)
		assert(error?.name === 'PreconditionFailed', `CopyObject stale ETag code differs: ${error?.name}`)
	  }

      await s3.send(new CopyObjectCommand({
        Bucket: bucket,
        Key: replacedKey,
        CopySource: `${bucket}/${objectKey}`,
        MetadataDirective: 'REPLACE',
        ContentType: 'application/octet-stream',
        CacheControl: 'no-store',
        Metadata: { origin: 'replacement' },
        TaggingDirective: 'REPLACE',
        Tagging: 'scope=destination&phase=replace',
      }))
      const replacedHead = await s3.send(new HeadObjectCommand({ Bucket: bucket, Key: replacedKey }))
      const replacedTags = await s3.send(new GetObjectTaggingCommand({ Bucket: bucket, Key: replacedKey }))
      assert(replacedHead.ContentType === 'application/octet-stream', 'CopyObject REPLACE did not replace Content-Type')
      assert(replacedHead.CacheControl === 'no-store', 'CopyObject REPLACE did not replace Cache-Control')
      assert(replacedHead.Metadata?.origin === 'replacement', 'CopyObject REPLACE did not replace user metadata')
      assert(tagMap(replacedTags.TagSet).scope === 'destination', 'CopyObject REPLACE did not replace object tags')
      assert(tagMap(replacedTags.TagSet).phase === 'replace', 'CopyObject REPLACE lost an object tag')
      await s3.send(new DeleteObjectCommand({ Bucket: bucket, Key: key }))
      await s3.send(new DeleteObjectCommand({ Bucket: bucket, Key: replacedKey }))
      return {
        status: response.$metadata.httpStatusCode,
        etag: Boolean(response.CopyObjectResult?.ETag),
        metadataDirective: 'COPY+REPLACE',
        taggingDirective: 'COPY+REPLACE',
      }
    })

    result.s3.uploadPartCopy = await optionalS3(async () => {
      const key = `${prefix}/data/copied-part.txt`
      const createdCopy = await s3.send(new CreateMultipartUploadCommand({ Bucket: bucket, Key: key }))
      try {
        const copied = await s3.send(new UploadPartCopyCommand({
          Bucket: bucket,
          Key: key,
          UploadId: createdCopy.UploadId,
          PartNumber: 1,
          CopySource: `${bucket}/${objectKey}`,
          CopySourceRange: 'bytes=0-6',
		  CopySourceIfMatch: head.ETag,
		  CopySourceIfUnmodifiedSince: new Date(0),
        }))
        await s3.send(new CompleteMultipartUploadCommand({
          Bucket: bucket,
          Key: key,
          UploadId: createdCopy.UploadId,
          MultipartUpload: { Parts: [{ PartNumber: 1, ETag: copied.CopyPartResult?.ETag }] },
        }))
        const copiedObject = await s3.send(new GetObjectCommand({ Bucket: bucket, Key: key }))
        const copiedBody = await copiedObject.Body.transformToString()
        assert(copiedBody === 'iceberg', `UploadPartCopy range body differs: ${copiedBody}`)
        await s3.send(new DeleteObjectCommand({ Bucket: bucket, Key: key }))
        return { status: copied.$metadata.httpStatusCode, etag: Boolean(copied.CopyPartResult?.ETag), body: copiedBody }
      } finally {
        await optionalS3(() => s3.send(new AbortMultipartUploadCommand({
          Bucket: bucket,
          Key: key,
          UploadId: createdCopy.UploadId,
        })))
      }
    })

    result.s3.invalidPartOrder = await optionalS3(async () => {
      const key = `${prefix}/data/invalid-part-order.txt`
      const createdInvalid = await s3.send(new CreateMultipartUploadCommand({ Bucket: bucket, Key: key }))
      try {
        try {
          await s3.send(new CompleteMultipartUploadCommand({
            Bucket: bucket,
            Key: key,
            UploadId: createdInvalid.UploadId,
            MultipartUpload: {
              Parts: [
                { PartNumber: 2, ETag: 'etag-2' },
                { PartNumber: 1, ETag: 'etag-1' },
              ],
            },
          }))
        } catch (error) {
          assert(error?.$metadata?.httpStatusCode === 400, `InvalidPartOrder status differs: ${error?.$metadata?.httpStatusCode}`)
          assert(error?.name === 'InvalidPartOrder', `InvalidPartOrder code differs: ${error?.name}`)
          return { status: error.$metadata.httpStatusCode, name: error.name }
        }
        throw new Error('out-of-order multipart completion unexpectedly succeeded')
      } finally {
        await optionalS3(() => s3.send(new AbortMultipartUploadCommand({
          Bucket: bucket,
          Key: key,
          UploadId: createdInvalid.UploadId,
        })))
      }
    })

	result.s3.invalidPart = await optionalS3(async () => {
	  const key = `${prefix}/data/invalid-part.txt`
	  const createdInvalid = await s3.send(new CreateMultipartUploadCommand({ Bucket: bucket, Key: key }))
	  try {
		const uploaded = await s3.send(new UploadPartCommand({
		  Bucket: bucket,
		  Key: key,
		  UploadId: createdInvalid.UploadId,
		  PartNumber: 1,
		  Body: Buffer.from('invalid-part-probe'),
		}))
		assert(Boolean(uploaded.ETag), 'UploadPart returned no ETag')
		try {
		  await s3.send(new CompleteMultipartUploadCommand({
			Bucket: bucket,
			Key: key,
			UploadId: createdInvalid.UploadId,
			MultipartUpload: { Parts: [{ PartNumber: 1, ETag: '"wrong-etag"' }] },
		  }))
		} catch (error) {
		  assert(error?.$metadata?.httpStatusCode === 400, `InvalidPart status differs: ${error?.$metadata?.httpStatusCode}`)
		  assert(error?.name === 'InvalidPart', `InvalidPart code differs: ${error?.name}`)
		  return { status: error.$metadata.httpStatusCode, name: error.name }
		}
		throw new Error('multipart completion with a mismatched ETag unexpectedly succeeded')
	  } finally {
		await optionalS3(() => s3.send(new AbortMultipartUploadCommand({
		  Bucket: bucket,
		  Key: key,
		  UploadId: createdInvalid.UploadId,
		})))
	  }
	})

    if (requireExtendedS3) {
	  for (const operation of ['tagging', 'multipartTagging', 'copyObject', 'uploadPartCopy', 'invalidPartOrder', 'invalidPart']) {
        assert(result.s3[operation]?.ok === true, `${operation} is required but failed: ${JSON.stringify(result.s3[operation])}`)
      }
    }

    result.s3.unregisteredPath = await optionalS3(async () => {
      const response = await s3.send(new GetObjectCommand({
        Bucket: bucket,
        Key: `unregistered-${suffix}/table/data.bin`,
      }))
      if (response.Body) await response.Body.transformToByteArray()
      return { status: response.$metadata.httpStatusCode }
    })
    assert(result.s3.unregisteredPath.ok === false && result.s3.unregisteredPath.status === 404,
      'unregistered Iceberg table path was not rejected with 404')

    await s3.send(new DeleteObjectCommand({ Bucket: bucket, Key: objectKey }))
    await s3.send(new DeleteObjectCommand({ Bucket: bucket, Key: multipartKey }))
    result.s3.delete = 204
    probeCompleted = true
  } finally {
    result.cleanup = {}
    if (multipart && bucket) {
      result.cleanup.multipart = await optionalS3(() => s3.send(new AbortMultipartUploadCommand({
        Bucket: bucket,
        Key: multipart.key,
        UploadId: multipart.id,
      })))
    }
    if (tableCreated) {
      result.cleanup.table = await optionalRest(
        'DELETE',
        `/iceberg/v1/${catalog}/namespaces/${namespace}/tables/${table}`,
        [204, 404]
      )
    }
    if (namespaceCreated) {
      result.cleanup.namespace = await optionalRest(
        'DELETE',
        `/iceberg/v1/${catalog}/namespaces/${namespace}`,
        [204, 404]
      )
    }
    result.cleanup.catalog = await optionalRest(
      'DELETE',
      `/iceberg/bucket/${catalog}`,
      catalogCreated ? [200, 204] : [200, 204, 404]
    )
    if (requireCatalogCleanup && probeCompleted && !result.cleanup.catalog.ok) {
      throw new Error(`catalog cleanup is required but failed: ${JSON.stringify(result.cleanup)}`)
    }
  }
}

async function rest(method, path, body, statuses) {
  const response = await fetch(`${baseURL}${path}`, {
    method,
    headers: {
      authorization: `Bearer ${token}`,
      ...(body === undefined ? {} : { 'content-type': 'application/json' }),
    },
    body: body === undefined ? undefined : JSON.stringify(body),
  })
  const text = await response.text()
  let decoded
  if (text) {
    try { decoded = JSON.parse(text) } catch { decoded = text }
  }
  if (!statuses.includes(response.status)) {
    throw new Error(`${method} ${path}: HTTP ${response.status}: ${text}`)
  }
  return decoded
}

async function optionalRest(method, path, statuses = [200, 204, 400, 404]) {
  try {
    return { ok: true, value: await rest(method, path, undefined, statuses) }
  } catch (error) {
    return errorShape(error)
  }
}

async function optionalS3(call) {
  try {
    return { ok: true, value: await call() }
  } catch (error) {
    return errorShape(error)
  }
}

function errorShape(error) {
  return {
    ok: false,
    name: error?.name || error?.Code || 'Error',
    status: error?.$metadata?.httpStatusCode,
    message: String(error?.message || error),
  }
}

function serviceToken(secret) {
  const header = b64url(JSON.stringify({ alg: 'HS256', typ: 'JWT' }))
  const payload = b64url(JSON.stringify({ role: 'service_role', exp: Math.floor(Date.now() / 1000) + 3600 }))
  const signingInput = `${header}.${payload}`
  const signature = createHmac('sha256', secret).update(signingInput).digest('base64url')
  return `${signingInput}.${signature}`
}

function b64url(value) {
  return Buffer.from(value).toString('base64url')
}

function createTablePayload(name) {
  return {
    name,
    properties: { purpose: 'blackbox' },
    schema: {
      type: 'struct',
      'schema-id': 0,
      'identifier-field-ids': [],
      fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
    },
    spec: { 'spec-id': 0, fields: [] },
    'write-order': { 'order-id': 0, fields: [] },
    'stage-create': false,
  }
}

function required(name) {
  const value = process.env[name]
  if (!value) throw new Error(`${name} is required`)
  return value
}

function assert(condition, message) {
  if (!condition) throw new Error(message)
}

function tagMap(tagSet) {
  return Object.fromEntries((tagSet || []).map((tag) => [tag.Key, tag.Value]))
}
