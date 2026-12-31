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

func TestScrapingBookCompleted_KeepsSensitiveContent(t *testing.T) {
	var book ScrapingBookCompleted
	if err := json.Unmarshal([]byte(`{"sensitiveContent":["pornografico","erotico"]}`), &book); err != nil {
		t.Fatal(err)
	}
	got, err := json.Marshal(book.SensitiveContent)
	if err != nil {
		t.Fatal(err)
	}
	const want = `["pornografico","erotico"]`
	if string(got) != want {
		t.Errorf("sensitiveContent = %s, want %s", got, want)
	}
}

// Absent must keep the default jitter, while 0 turns it off.
func TestWebsiteConfig_TellsNoJitterFromAbsent(t *testing.T) {
	var absent, none WebsiteConfig
	if err := json.Unmarshal([]byte(`{"downloadJitterMs":null}`), &absent); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(`{"downloadJitterMs":0}`), &none); err != nil {
		t.Fatal(err)
	}
	if absent.DownloadJitterMs != nil {
		t.Errorf("null = %v, want nil", *absent.DownloadJitterMs)
	}
	if none.DownloadJitterMs == nil || *none.DownloadJitterMs != 0 {
		t.Errorf("0 = %v, want 0", none.DownloadJitterMs)
	}
}
