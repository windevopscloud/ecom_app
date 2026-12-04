{{- define "service.name" -}}
{{- .Release.Name -}}
{{- end -}}

{{- define "service.labels" -}}
app.kubernetes.io/name: {{ include "service.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: ecom
{{- end -}}

{{- define "service.selector" -}}
app.kubernetes.io/name: {{ include "service.name" . }}
{{- end -}}

{{- define "service.image" -}}
{{- printf "%s/%s:%s" (toString .Values.image.registry) (toString .Values.image.repository) (toString .Values.image.tag) -}}
{{- end -}}
