{{- define "icekube.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "icekube.fullname" -}}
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

{{- define "icekube.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "icekube.labels" -}}
helm.sh/chart: {{ include "icekube.chart" . }}
{{ include "icekube.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "icekube.selectorLabels" -}}
app.kubernetes.io/name: {{ include "icekube.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- /* Selects the streaming pods only, not those of the compactor CronJob. */ -}}
{{- define "icekube.serverSelectorLabels" -}}
{{ include "icekube.selectorLabels" . }}
app.kubernetes.io/component: server
{{- end -}}

{{- define "icekube.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "icekube.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{- /* ConfigMap with the kubeconfig, or empty to use kubeconfig.existingSecret. */ -}}
{{- define "icekube.kubeconfigConfigMap" -}}
{{- if .Values.kubeconfig.existingConfigMap -}}
{{- .Values.kubeconfig.existingConfigMap -}}
{{- else if .Values.discovery.enabled -}}
{{- printf "%s-clusters" (include "icekube.fullname" .) -}}
{{- end -}}
{{- end -}}

{{- /* Not empty if there is no kubeconfig, so that only this cluster is streamed. */ -}}
{{- define "icekube.inCluster" -}}
{{- if not (or (include "icekube.kubeconfigConfigMap" .) .Values.kubeconfig.existingSecret) -}}true{{- end -}}
{{- end -}}

{{- /* cloudAuth section of config.yaml. */ -}}
{{- define "icekube.cloudAuthConfig" -}}
{{- if .Values.cloudAuth.enabled -}}
cloudAuth:
  aws:
    roleARN: {{ .Values.cloudAuth.aws.roleARN | quote }}
  {{- if .Values.cloudAuth.gcp.workloadIdentityProvider }}
  gcp:
    credentialsFile: /var/run/secrets/icekube/tokens/gcp-credentials.json
  {{- end }}
  azure:
    clientID: {{ .Values.cloudAuth.azure.clientID | quote }}
    tenantID: {{ .Values.cloudAuth.azure.tenantID | quote }}
{{- end -}}
{{- end -}}

{{- define "icekube.cloudAuthVolumeMount" -}}
- name: cloud-tokens
  mountPath: /var/run/secrets/icekube/tokens
  readOnly: true
{{- end -}}

{{- /* Tokens of the ServiceAccount, each only valid for one cloud. */ -}}
{{- define "icekube.cloudAuthVolume" -}}
{{- $expiration := int64 .Values.cloudAuth.tokenExpirationSeconds -}}
- name: cloud-tokens
  projected:
    sources:
      - serviceAccountToken:
          path: aws
          audience: {{ .Values.cloudAuth.aws.audience }}
          expirationSeconds: {{ $expiration }}
      - serviceAccountToken:
          path: azure
          audience: {{ .Values.cloudAuth.azure.audience }}
          expirationSeconds: {{ $expiration }}
      - serviceAccountToken:
          path: azure-china
          audience: api://AzureADTokenExchangeChina
          expirationSeconds: {{ $expiration }}
      - serviceAccountToken:
          path: azure-government
          audience: api://AzureADTokenExchangeUSGov
          expirationSeconds: {{ $expiration }}
      {{- with .Values.cloudAuth.gcp.workloadIdentityProvider }}
      - serviceAccountToken:
          path: gcp
          audience: https://iam.googleapis.com/{{ . }}
          expirationSeconds: {{ $expiration }}
      - configMap:
          name: {{ include "icekube.fullname" $ }}
          items:
            - key: gcp-credentials.json
              path: gcp-credentials.json
      {{- end }}
{{- end -}}

{{- define "icekube.image" -}}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) -}}
{{- end -}}

{{- /* Port icekube serves /metrics and /healthz on, taken from config.metricsAddr. */ -}}
{{- define "icekube.metricsPort" -}}
{{- regexFind "[0-9]+$" (default ":9090" .Values.config.metricsAddr) | required "config.metricsAddr must end in a port, e.g. \":9090\"" -}}
{{- end -}}

{{- /* podAnnotations, with prometheus.io/port following the metrics port unless set. */ -}}
{{- define "icekube.podAnnotations" -}}
{{- $annotations := deepCopy (default dict .Values.podAnnotations) -}}
{{- if and (hasKey $annotations "prometheus.io/scrape") (not (hasKey $annotations "prometheus.io/port")) -}}
{{- $_ := set $annotations "prometheus.io/port" (include "icekube.metricsPort" .) -}}
{{- end -}}
{{- with $annotations }}{{ toYaml . }}{{ end -}}
{{- end -}}
