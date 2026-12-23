{{- define "kiba.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "kiba.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "kiba.labels" -}}
app.kubernetes.io/name: {{ include "kiba.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end -}}

{{- define "kiba.shardEndpoints" -}}
{{- $full := include "kiba.fullname" . -}}
{{- $ns := .Release.Namespace -}}
{{- $port := int .Values.engine.port -}}
{{- $count := int .Values.engine.shards -}}
{{- range $i, $_ := until $count -}}
{{- if $i }},{{ end -}}
{{ printf "%s-shard-%d.%s-shards.%s.svc.cluster.local:%d" $full $i $full $ns $port }}
{{- end -}}
{{- end -}}
