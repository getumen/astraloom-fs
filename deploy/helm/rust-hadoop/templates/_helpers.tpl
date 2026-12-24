{{/*
Expand the name of the chart.
*/}}
{{- define "rust-hadoop.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
*/}}
{{- define "rust-hadoop.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "rust-hadoop.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "rust-hadoop.labels" -}}
helm.sh/chart: {{ include "rust-hadoop.chart" . }}
{{ include "rust-hadoop.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "rust-hadoop.selectorLabels" -}}
app.kubernetes.io/name: {{ include "rust-hadoop.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
The Secret with the mutual-TLS certificate of a role (ca.crt, tls.crt,
tls.key): (list . "master").
*/}}
{{- define "rust-hadoop.tlsSecret" -}}
{{- $ctx := index . 0 }}{{- $role := index . 1 }}
{{- default (printf "%s-tls-%s" (include "rust-hadoop.fullname" $ctx) $role) (index $ctx.Values.tls.secrets $role) }}
{{- end }}

{{/*
Comma-separated addresses of the Masters that this release has. ChunkServers and
the gateway start with them, and learn from any of them which there are.
*/}}
{{- define "rust-hadoop.masters" -}}
{{- $fullname := include "rust-hadoop.fullname" . -}}
{{- $port := .Values.metaserver.port -}}
{{- $count := int .Values.metaserver.replicaCount -}}
{{- $addrs := list -}}
{{- range $i := until $count -}}
{{- $addrs = append $addrs (printf "%s-metaserver-%d.%s-metaserver-headless:%v" $fullname $i $fullname $port) -}}
{{- end -}}
{{- join "," $addrs -}}
{{- end }}

{{/*
The Secret with the access keys of the S3 gateway.
*/}}
{{- define "rust-hadoop.s3AuthSecret" -}}
{{- .Values.s3server.auth.existingSecret | default (printf "%s-s3server-auth" (include "rust-hadoop.fullname" .)) }}
{{- end }}

{{/*
Not empty if that Secret has a keys file.
*/}}
{{- define "rust-hadoop.s3KeysFile" -}}
{{- $auth := .Values.s3server.auth }}
{{- if and $auth.enabled (or $auth.existingSecretHasKeys (and $auth.keys (not $auth.existingSecret))) }}true{{ end }}
{{- end }}
