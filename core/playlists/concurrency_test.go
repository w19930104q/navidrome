package playlists_test

import (
	"context"
	"sync"

	"github.com/navidrome/navidrome/core/artwork"
	"github.com/navidrome/navidrome/core/playlists"
	"github.com/navidrome/navidrome/db"
	"github.com/navidrome/navidrome/model"
	"github.com/navidrome/navidrome/model/request"
	"github.com/navidrome/navidrome/persistence"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("Playlist concurrent edits", func() {
	var ds model.DataStore
	var ps playlists.Playlists
	var ctx context.Context

	BeforeEach(func() {
		ctx = GinkgoT().Context()
		ds = persistence.New(db.Db())
		putUsers(ctx, ds, "123")
		putLibraryRoot(ctx, ds, model.DefaultLibraryID)
		ps = playlists.NewPlaylists(ds, artwork.NewUploader(ds))
		ctx = request.WithUser(ctx, model.User{ID: "123"})
	})

	// runConcurrently starts every operation together so the transactions interleave, and returns
	// the first error each one produced.
	runConcurrently := func(ops ...func() error) []error {
		start := make(chan struct{})
		var wg sync.WaitGroup
		errs := make([]error, len(ops))
		for i, op := range ops {
			wg.Add(1)
			go func(i int, op func() error) {
				defer wg.Done()
				<-start
				errs[i] = op()
			}(i, op)
		}
		close(start)
		wg.Wait()
		return errs
	}

	It("keeps both an append and a delete that target different tracks", func() {
		putPlaylists(ctx, ds, &model.Playlist{ID: "pls-conc", Name: "Concurrent", OwnerID: "123"})
		base := putTracks(ctx, ds, model.DefaultLibraryID,
			"b/1.mp3", "b/2.mp3", "b/3.mp3", "b/4.mp3", "b/5.mp3", "b/6.mp3")
		_, err := ds.Playlist().Tracks(ctx, "pls-conc", false).Add(ctx, base)
		Expect(err).ToNot(HaveOccurred())
		extra := putTracks(ctx, ds, model.DefaultLibraryID, "c/1.mp3", "c/2.mp3")

		errs := runConcurrently(
			func() error { _, e := ps.AddTracks(ctx, "pls-conc", extra); return e },
			// The child deletes the first two tracks it sees; adds always append past the end.
			func() error { return ps.RemoveTracks(ctx, "pls-conc", []string{"1", "2"}) },
		)
		for _, err := range errs {
			Expect(err).ToNot(HaveOccurred())
		}

		final := storedPlaylist(ctx, ds, "pls-conc")
		Expect(trackIDs(final)).To(ConsistOf(base[2], base[3], base[4], base[5], extra[0], extra[1]))
		Expect(final.SongCount).To(Equal(6))
	})

	It("keeps every distinct song when two clients add different sets at once", func() {
		putPlaylists(ctx, ds, &model.Playlist{ID: "pls-distinct", Name: "Concurrent", OwnerID: "123"})
		phoneSongs := putTracks(ctx, ds, model.DefaultLibraryID, "p/1.mp3", "p/2.mp3")
		childSongs := putTracks(ctx, ds, model.DefaultLibraryID, "k/1.mp3", "k/2.mp3", "k/3.mp3")

		errs := runConcurrently(
			func() error { _, e := ps.AddTracks(ctx, "pls-distinct", phoneSongs); return e },
			func() error { _, e := ps.AddTracks(ctx, "pls-distinct", childSongs); return e },
		)
		for _, err := range errs {
			Expect(err).ToNot(HaveOccurred())
		}

		final := storedPlaylist(ctx, ds, "pls-distinct")
		Expect(trackIDs(final)).To(ConsistOf(phoneSongs[0], phoneSongs[1], childSongs[0], childSongs[1], childSongs[2]))
		Expect(final.SongCount).To(Equal(5))
	})

	It("serializes repeated adds of the same tracks without corrupting the playlist", func() {
		putPlaylists(ctx, ds, &model.Playlist{ID: "pls-add", Name: "Concurrent", OwnerID: "123"})
		base := putTracks(ctx, ds, model.DefaultLibraryID, "b/1.mp3", "b/2.mp3")
		_, err := ds.Playlist().Tracks(ctx, "pls-add", false).Add(ctx, base)
		Expect(err).ToNot(HaveOccurred())
		extra := putTracks(ctx, ds, model.DefaultLibraryID, "c/1.mp3", "c/2.mp3", "c/3.mp3")

		const retries = 8
		ops := make([]func() error, retries)
		for i := range ops {
			ops[i] = func() error { _, e := ps.AddTracks(ctx, "pls-add", extra); return e }
		}
		for _, err := range runConcurrently(ops...) {
			Expect(err).ToNot(HaveOccurred())
		}

		final := storedPlaylist(ctx, ds, "pls-add")
		Expect(trackIDs(final)).To(ConsistOf(append(base, extra...)))
		Expect(final.SongCount).To(Equal(5))
	})

	It("keeps counters consistent while many adds and deletes interleave", func() {
		putPlaylists(ctx, ds, &model.Playlist{ID: "pls-many", Name: "Concurrent", OwnerID: "123"})
		base := putTracks(ctx, ds, model.DefaultLibraryID,
			"b/1.mp3", "b/2.mp3", "b/3.mp3", "b/4.mp3", "b/5.mp3",
			"b/6.mp3", "b/7.mp3", "b/8.mp3", "b/9.mp3", "b/10.mp3")
		_, err := ds.Playlist().Tracks(ctx, "pls-many", false).Add(ctx, base)
		Expect(err).ToNot(HaveOccurred())
		extra := putTracks(ctx, ds, model.DefaultLibraryID, "c/1.mp3", "c/2.mp3")

		const rounds = 6
		ops := make([]func() error, 0, rounds*2)
		for range rounds {
			ops = append(ops, func() error { _, e := ps.AddTracks(ctx, "pls-many", extra); return e })
		}
		// Delete the two leading positions repeatedly; later deletes find them already gone and
		// succeed as no-ops, which is the idempotent behavior a retried delete relies on.
		for range rounds {
			ops = append(ops, func() error { return ps.RemoveTracks(ctx, "pls-many", []string{"1", "2"}) })
		}
		for _, err := range runConcurrently(ops...) {
			Expect(err).ToNot(HaveOccurred())
		}

		final := storedPlaylist(ctx, ds, "pls-many")
		Expect(final.SongCount).To(Equal(len(final.Tracks)))
		// No row may carry a duplicate position after the interleaved renumbering.
		positions, err := ds.Playlist().Tracks(ctx, "pls-many", false).
			GetPositionIDs(ctx, model.QueryOptions{Sort: "id"})
		Expect(err).ToNot(HaveOccurred())
		Expect(positions).To(HaveLen(len(final.Tracks)))
	})
})
