#!/usr/bin/env node
import { createHash } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { pathToFileURL } from 'node:url';
import { notifyCloudRelease } from './notify-cloud-release.mjs';

export async function recoverCloudRegistration(record, env = process.env, fetchImpl = fetch) {
  const { version, commitId, branch, imageDigest, managedBedrock, releaseCode } = record;
  if (!/^[1-9]\d*$/.test(env.RELEASE_RUN_ID) || !/^\d+\.\d+\.\d+$/.test(version)
      || !/^[0-9a-f]{40}$/.test(commitId) || !/^sha256:[0-9a-f]{64}$/.test(imageDigest)
      || !/^(main|maintenance\/\d+\.\d+)$/.test(branch) || releaseCode !== env.CLOUD_RELEASE_CODE) {
    throw new Error('Invalid Cloud registration inputs or changed release channel');
  }

  async function read(url, headers) {
    const response = await fetchImpl(url, { headers, redirect: 'error', signal: AbortSignal.timeout(30_000) });
    if (!response.ok) throw new Error(`Could not verify published Cloud inputs (HTTP ${response.status})`);
    return response;
  }

  const tag = `v${version}`;
  const ref = await read(`https://api.github.com/repos/tapstate/tapstate/commits/${tag}`, {
    Authorization: `Bearer ${env.GITHUB_TOKEN}`, Accept: 'application/vnd.github.sha',
  });
  if ((await ref.text()).trim() !== commitId) throw new Error('Release tag no longer matches the approved commit');

  const image = 'ghcr.io/tapstate/tapstate-cloud';
  const pull = await read('https://ghcr.io/token?service=ghcr.io&scope=repository:tapstate/tapstate-cloud:pull');
  const { token } = await pull.json();
  const manifest = await read(`https://ghcr.io/v2/tapstate/tapstate-cloud/manifests/${version}`, {
    Authorization: `Bearer ${token}`,
    Accept: 'application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.list.v2+json',
  });
  const digest = createHash('sha256').update(new Uint8Array(await manifest.arrayBuffer())).digest('hex');
  if (`sha256:${digest}` !== imageDigest) throw new Error('Published Cloud image digest changed');

  return notifyCloudRelease({
    ...env,
    RELEASE_VERSION: version, RELEASE_TAG: tag, RELEASE_SHA: commitId, RELEASE_BRANCH: branch,
    RELEASE_RUN_URL: `https://github.com/tapstate/tapstate/actions/runs/${env.RELEASE_RUN_ID}`,
    CLOUD_IMAGE: `${image}@${imageDigest}`, CLOUD_IMAGE_TAG: `${image}:${version}`,
    CLOUD_IMAGE_DIGEST: imageDigest, CLOUD_MANAGED_BEDROCK: managedBedrock,
  }, fetchImpl);
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  try {
    const record = JSON.parse(await readFile(process.argv[2], 'utf8'));
    console.log(await recoverCloudRegistration(record));
  } catch (error) {
    console.error(error.message);
    process.exitCode = 1;
  }
}
