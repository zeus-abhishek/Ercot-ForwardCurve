window.dash_clientside = Object.assign({}, window.dash_clientside, {
  utils: {
    focusAddEmptyCount: function(n_clicks) {
      setTimeout(function () {
        const el = document.getElementById("crud-add-empty-count")
        if (el) {
          el.focus()
          el.select()
        }
      }, 50)
      return window.dash_clientside.no_update
    },

    pasteFromClipboard: async function(n_clicks, schemaCols) {
      if (!n_clicks) {
        return window.dash_clientside.no_update
      }

      try {
        const text = await navigator.clipboard.readText()

        if (!text || !text.trim()) {
          return { rows: [], error: "Clipboard is empty" }
        }

        const cols = Array.isArray(schemaCols) ? schemaCols : []
        if (!cols.length) {
          return { rows: [], error: "No schema loaded yet" }
        }

        const lines = text
          .split(/\r?\n/)
          .filter(x => x.trim() !== "")

        if (!lines.length) {
          return { rows: [], error: "Clipboard has no usable rows" }
        }

        const parsedRows = lines.map(line => line.split("\t"))
        const rows = parsedRows.map(values => {
          const row = {}
          cols.forEach((c, i) => {
            row[c] = values[i] !== undefined ? values[i] : ""
          })
          row["_row_id"] = crypto.randomUUID()
          row["_new"] = true
          return row
        })

        return { rows: rows, error: null }
      } catch (err) {
        return {
          rows: [],
          error: (err && err.message) ? err.message : "Unable to read clipboard"
        }
      }
    }
  }
})