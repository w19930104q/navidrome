package persistence

import (
	"context"
	"fmt"
	"strconv"
	"testing"

	"github.com/navidrome/navidrome/conf"
	"github.com/navidrome/navidrome/db"
	"github.com/navidrome/navidrome/model"
	"github.com/navidrome/navidrome/model/request"
	"github.com/navidrome/navidrome/tests"
)

// BenchmarkPlaylist3000 measures the cost of one add and one delete on a 3000-track playlist,
// the size called out in the playlist concurrency requirement (must answer within 2s).
func BenchmarkPlaylist3000(b *testing.B) {
	tests.Init(b, true)
	conf.Update(func(c *conf.Options) { c.DbPath = "file::memory:?cache=shared&_foreign_keys=on" })
	defer db.Init(b.Context())()

	ctx := request.WithUser(b.Context(), model.User{ID: "userid", UserName: "userid", IsAdmin: true})
	ds := New(testDB())
	if err := ds.User().Put(ctx, &model.User{ID: "userid", UserName: "userid"}); err != nil {
		b.Fatal(err)
	}

	pls := model.Playlist{Name: "Big Playlist", OwnerID: "userid"}
	if err := ds.Playlist().Put(ctx, &pls); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = ds.Playlist().Delete(ctx, pls.ID) })

	tracks := plsRepoTracks(b, ctx, ds, pls.ID)
	ids := make([]string, 3000)
	for i := range ids {
		mf := &model.MediaFile{LibraryID: model.DefaultLibraryID, Path: fmt.Sprintf("bench/%d.mp3", i)}
		if err := ds.MediaFile().Put(ctx, mf); err != nil {
			b.Fatal(err)
		}
		ids[i] = mf.ID
	}
	if _, err := tracks.Add(ctx, ids); err != nil {
		b.Fatal(err)
	}
	initialCount := len(ids)

	b.Run("add_one", func(b *testing.B) {
		for i := 0; b.Loop(); i++ {
			other := &model.MediaFile{LibraryID: model.DefaultLibraryID, Path: fmt.Sprintf("bench/added-%d.mp3", i)}
			if err := ds.MediaFile().Put(ctx, other); err != nil {
				b.Fatal(err)
			}
			if _, err := tracks.Add(ctx, []string{other.ID}); err != nil {
				b.Fatal(err)
			}
			if err := tracks.Delete(ctx, strconv.Itoa(initialCount+i+1)); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("delete_one", func(b *testing.B) {
		for b.Loop() {
			// Delete the last position so the playlist length stays near 3000 across iterations.
			count, err := tracks.CountAll(ctx)
			if err != nil {
				b.Fatal(err)
			}
			if err := tracks.Delete(ctx, strconv.Itoa(int(count))); err != nil {
				b.Fatal(err)
			}
			other := &model.MediaFile{LibraryID: model.DefaultLibraryID, Path: fmt.Sprintf("bench/readded-%d.mp3", b.N)}
			if err := ds.MediaFile().Put(ctx, other); err != nil {
				b.Fatal(err)
			}
			if _, err := tracks.Add(ctx, []string{other.ID}); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func plsRepoTracks(b *testing.B, ctx context.Context, ds model.DataStore, playlistID string) model.PlaylistTrackRepository {
	b.Helper()
	tracks := ds.Playlist().Tracks(ctx, playlistID, false)
	if tracks == nil {
		b.Fatal("nil tracks repository")
	}
	return tracks
}
