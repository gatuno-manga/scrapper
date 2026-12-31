package models

import (
	"encoding/json"
	"testing"
)

// The script result goes through these types on its way to the API: a field
// they do not have is lost without an error.
func TestScrapingBookCompleted_KeepsTheScanGroupsOfTheScript(t *testing.T) {
	const chapter = `{"title":"One","url":"https://example.com/1","index":1,"scanGroups":[{"name":"Alfa","url":"https://alfa.example"},{"name":"Beta"}]}`
	for name, chapters := range map[string]string{
		"list":         `[` + chapter + `]`,
		"per language": `{"en-US":[` + chapter + `]}`,
	} {
		t.Run(name, func(t *testing.T) {
			var book ScrapingBookCompleted
			if err := json.Unmarshal([]byte(`{"chapters":`+chapters+`}`), &book); err != nil {
				t.Fatal(err)
			}
			got, err := json.Marshal(book.Chapters)
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != chapters {
				t.Errorf("chapters = %s, want %s", got, chapters)
			}
		})
	}
}
