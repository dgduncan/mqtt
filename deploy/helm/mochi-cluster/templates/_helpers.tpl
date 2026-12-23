{{- define "mochi.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "mochi.fullname" -}}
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

{{- define "mochi.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" }}
{{ include "mochi.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "mochi.selectorLabels" -}}
app.kubernetes.io/name: {{ include "mochi.name" . }}
app.kubernetes.io/instance: {{ .Release.Name | quote }}
{{- end }}

{{- define "mochi.peers" -}}
{{ include "mochi.fullname" . }}-peers
{{- end }}

{{- define "mochi.image" -}}
{{- if .Values.image.digest -}}
{{ .Values.image.repository }}@{{ .Values.image.digest }}
{{- else -}}
{{ .Values.image.repository }}:{{ .Values.image.tag | default .Chart.AppVersion }}
{{- end }}
{{- end }}

{{- define "mochi.gossipSecret" -}}
{{- .Values.cluster.gossipKey.existingSecret | default (printf "%s-gossip" (include "mochi.fullname" .)) }}
{{- end }}

{{- define "mochi.authSecret" -}}
{{- .Values.auth.existingSecret | default (printf "%s-auth" (include "mochi.fullname" .)) }}
{{- end }}

{{- define "mochi.useAuthFile" -}}
{{- if or .Values.auth.existingSecret .Values.auth.ledger }}true{{ end }}
{{- end }}

{{/* Hash and mount exactly the same non-secret JSON. */}}
{{- define "mochi.tenantPolicy" -}}
{{- omit .Values.tenantPolicy "enabled" "ledgerSecret" | mustToJson -}}
{{- end }}

{{/* Helm --set passes yes/no as strings. A raw "no" is truthy in a template. */}}
{{- define "mochi.listeners" -}}
{{- $enabled := dict -}}
{{- range $name := list "plainMQTT" "tls" "websocket" -}}
  {{- $value := (index $.Values $name).enabled | toString | lower -}}
  {{- if not (eq $value "true" "false" "yes" "no") -}}
    {{- fail (printf "%s.enabled must be true, false, yes or no" $name) -}}
  {{- end -}}
  {{- $_ := set $enabled $name (eq $value "true" "yes") -}}
{{- end -}}
{{- toJson $enabled -}}
{{- end }}

{{/* Resolve only the release name, without evaluating values as templates. */}}
{{- define "mochi.clientFrom" -}}
{{- $sources := .Values.networkPolicy.clientFrom -}}
{{- if and (ne $sources nil) (not (kindIs "slice" $sources)) -}}
  {{- fail "networkPolicy.clientFrom must be a list of NetworkPolicyPeer entries or null" -}}
{{- end -}}
{{- range $peer := $sources -}}
  {{- if or (not (kindIs "map" $peer)) (not (or (hasKey $peer "podSelector") (hasKey $peer "namespaceSelector") (hasKey $peer "ipBlock"))) -}}
    {{- fail "Each networkPolicy.clientFrom entry needs a podSelector, namespaceSelector or ipBlock" -}}
  {{- end -}}
{{- end -}}
{{- $sources | toJson | replace "{{ .Release.Name }}" .Release.Name -}}
{{- end }}
