#!/usr/bin/env bash
set -euo pipefail

sonar_api() {
  local endpoint="$1"
  shift
  curl --fail --silent --show-error --max-time 30 --user "$SONAR_TOKEN:" \
    --get "${SONAR_HOST_URL%/}/api/$endpoint" "$@"
}

current_version() {
  sonar_api project_analyses/search --data-urlencode project=tapstate \
    --data-urlencode category=VERSION --data-urlencode ps=1 |
    jq -er '.analyses | if type != "array" then error("invalid SonarQube history")
      else ([.[0].events[]? | select(.category == "VERSION") | .name][0] // "") end'
}

if [ "$1" = current ]; then
  current_version
  exit
fi

version="$2"
sha="$3"
task_file="$RUNNER_TEMP/release-sonar-task.txt"
rm -f "$task_file"
scanner_status=0
mvn -B -Dmaven.repo.local="$RUNNER_TEMP/m2" sonar:sonar \
  -Dsonar.projectKey=tapstate -Dsonar.branch.name=main \
  "-Dsonar.host.url=$SONAR_HOST_URL" "-Dsonar.login=$SONAR_TOKEN" \
  "-Dsonar.projectVersion=$version" "-Dsonar.scm.revision=$sha" \
  "-Dsonar.scanner.metadataFilePath=$task_file" \
  -Dsonar.qualitygate.wait=true -Dsonar.qualitygate.timeout=1800 || scanner_status=$?

if [ ! -s "$task_file" ]; then
  echo '::error::SonarQube analysis upload did not complete.'
  exit 1
fi

task_id="$(sed -n 's/^ceTaskId=//p' "$task_file")"
analysis="$(sonar_api ce/task --data-urlencode "id=$task_id" | jq -er '.task | [.status, (.analysisId // "")] | @tsv')"
IFS=$'\t' read -r processing analysis_id <<< "$analysis"
if [ "$processing" != SUCCESS ] || [ -z "$analysis_id" ]; then
  echo "::error::SonarQube received the upload but processing is $processing."
  exit 1
fi
if [ "$(current_version)" != "$version" ]; then
  echo "::error::SonarQube processed the analysis but the main version event is missing for $version."
  exit 1
fi

gate="$(sonar_api qualitygates/project_status --data-urlencode "analysisId=$analysis_id" | jq -er '.projectStatus.status')"
# The backticks are Markdown code spans.
# shellcheck disable=SC2016
printf 'SonarQube main recorded version `%s` for commit `%s`. Analysis `%s`. Quality gate: %s.\n' \
  "$version" "$sha" "$analysis_id" "$gate" >> "$GITHUB_STEP_SUMMARY"
if [ "$gate" != OK ]; then
  echo "::error::SonarQube main recorded $version, but the quality gate returned $gate."
  exit 1
fi
if [ "$scanner_status" != 0 ]; then
  echo "::notice::The scanner returned $scanner_status; SonarQube confirms the analysis and a passing quality gate."
fi
echo 'release-status=recorded' >> "$GITHUB_OUTPUT"
