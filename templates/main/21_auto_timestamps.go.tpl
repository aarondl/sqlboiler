{{/* SQLite returns TIME as text. Keep the driver's string and null.String
     fields so the model can read back the clock value written here. */}}
{{- define "timestamp_assign" -}}
	{{- $clock := and (eq .driver "sqlite3") (eq (trim (first (splitList "(" .col.DBType))) "TIME") -}}
	{{- $plain := and $clock (eq .col.Type "string") -}}
	{{- $nullable := and $clock (eq .col.Type "null.String") -}}
	{{- if .ifZero }}
		{{- if $plain }}
		if o.{{.field}} == "" {
		{{- else if or $nullable (eq .col.Type "time.Time") }}
		if o.{{.field}}.IsZero() {
		{{- else }}
		if queries.MustTime(o.{{.field}}).IsZero() {
		{{- end }}
	{{- end }}
	{{- if $plain }}
		o.{{.field}} = currTime.Format(time.TimeOnly)
	{{- else if $nullable }}
		o.{{.field}}.SetValid(currTime.Format(time.TimeOnly))
	{{- else if eq .col.Type "time.Time" }}
		o.{{.field}} = currTime
	{{- else }}
		queries.SetScanner(&o.{{.field}}, currTime)
	{{- end }}
	{{- if .ifZero }}
		}
	{{- end }}
{{- end -}}
{{- define "timestamp_insert_helper" -}}
	{{- if not .NoAutoTimestamps -}}
	{{- $alias := .Aliases.Table .Table.Name -}}
	{{- $colNames := .Table.Columns | columnNames -}}
	{{if containsAny $colNames (or $.AutoColumns.Created "created_at") (or $.AutoColumns.Updated "updated_at")}}
		{{if not .NoContext -}}
	if !boil.TimestampsAreSkipped(ctx) {
		{{end -}}
		currTime := time.Now().In(boil.GetLocation())
		{{range $ind, $col := .Table.Columns}}
		    {{- $colAlias := $alias.Column $col.Name -}}
			{{- if eq $col.Name (or $.AutoColumns.Created "created_at") (or $.AutoColumns.Updated "updated_at") -}}
				{{- template "timestamp_assign" (dict "driver" $.DriverName "col" $col "field" $colAlias "ifZero" true) }}
			{{- end -}}
		{{end}}
		{{if not .NoContext -}}
	}
		{{end -}}
	{{end}}
	{{- end}}
{{- end -}}
{{- define "timestamp_update_helper" -}}
	{{- if not .NoAutoTimestamps -}}
	{{- $alias := .Aliases.Table .Table.Name -}}
	{{- $colNames := .Table.Columns | columnNames -}}
	{{if containsAny $colNames (or $.AutoColumns.Updated "updated_at")}}
		{{if not .NoContext -}}
	if !boil.TimestampsAreSkipped(ctx) {
		{{end -}}
		currTime := time.Now().In(boil.GetLocation())
		{{range $ind, $col := .Table.Columns}}
	        {{- $colAlias := $alias.Column $col.Name -}}
			{{- if eq $col.Name (or $.AutoColumns.Updated "updated_at") -}}
				{{- template "timestamp_assign" (dict "driver" $.DriverName "col" $col "field" $colAlias "ifZero" false) }}
			{{- end -}}
		{{end}}
		{{if not .NoContext -}}
	}
		{{end -}}
	{{end}}
	{{- end}}
{{end -}}
{{- define "timestamp_upsert_helper" -}}
	{{- if not .NoAutoTimestamps -}}
	{{- $alias := .Aliases.Table .Table.Name -}}
	{{- $colNames := .Table.Columns | columnNames -}}
	{{if containsAny $colNames (or $.AutoColumns.Created "created_at") (or $.AutoColumns.Updated "updated_at")}}
		{{if not .NoContext -}}
	if !boil.TimestampsAreSkipped(ctx) {
		{{end -}}
	currTime := time.Now().In(boil.GetLocation())
		{{range $ind, $col := .Table.Columns}}
		    {{- $colAlias := $alias.Column $col.Name -}}
			{{- if eq $col.Name (or $.AutoColumns.Created "created_at") -}}
				{{- template "timestamp_assign" (dict "driver" $.DriverName "col" $col "field" $colAlias "ifZero" true) }}
			{{- end -}}
			{{- if eq $col.Name (or $.AutoColumns.Updated "updated_at") -}}
				{{- template "timestamp_assign" (dict "driver" $.DriverName "col" $col "field" $colAlias "ifZero" false) }}
			{{- end -}}
		{{end}}
		{{if not .NoContext -}}
	}
		{{end -}}
	{{end}}
	{{- end}}
{{end -}}
