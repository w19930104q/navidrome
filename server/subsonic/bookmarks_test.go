package subsonic

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/navidrome/navidrome/db"
	"github.com/navidrome/navidrome/model"
	"github.com/navidrome/navidrome/model/request"
	"github.com/navidrome/navidrome/persistence"
	"github.com/navidrome/navidrome/persistence/persistencetest"
	"github.com/navidrome/navidrome/server/subsonic/responses"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("Bookmarks", func() {
	var router *Router
	var ds model.DataStore
	var ctx context.Context

	bookmarkedIDs := func() []string {
		GinkgoHelper()
		bookmarks, err := ds.MediaFile().GetBookmarks(ctx)
		Expect(err).ToNot(HaveOccurred())
		ids := make([]string, len(bookmarks))
		for i, b := range bookmarks {
			ids[i] = b.Item.ID
		}
		return ids
	}

	BeforeEach(func() {
		ctx = request.WithUser(GinkgoT().Context(), model.User{ID: "u1", UserName: "u1"})
		ds = persistence.New(db.Db())
		Expect(ds.Library().Put(ctx, &model.Library{ID: 2, Name: "Private", Path: "/private"})).To(Succeed())
		putUsers(ctx, ds, model.User{ID: "u1", UserName: "u1"})
		persistencetest.PutMediaFiles(ctx, ds, model.MediaFile{ID: "visible"}, model.MediaFile{ID: "hidden", LibraryID: 2})
		router = New(ds, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	})

	Describe("CreateBookmark", func() {
		It("rejects an id the user cannot read", func() {
			r := newGetRequest("id=hidden", "position=1").WithContext(ctx)

			_, err := router.CreateBookmark(r)

			Expect(err).To(HaveOccurred())
			Expect(mapToSubsonicError(err).code).To(Equal(responses.ErrorDataNotFound))
			Expect(bookmarkedIDs()).To(BeEmpty())
		})

		It("accepts an id the user can read", func() {
			r := newGetRequest("id=visible", "position=1").WithContext(ctx)

			_, err := router.CreateBookmark(r)

			Expect(err).ToNot(HaveOccurred())
			Expect(bookmarkedIDs()).To(ConsistOf("visible"))
		})
	})

	Context("when some queued tracks fail to load", func() {
		BeforeEach(func() {
			Expect(ds.PlayQueue().Store(ctx, &model.PlayQueue{UserID: "u1", Items: model.MediaFiles{{ID: "visible"}}})).To(Succeed())
			router = New(persistencetest.Stub(ds, persistencetest.Repos{PlayQueue: func(r model.PlayQueueRepository) model.PlayQueueRepository {
				return incompletePlayQueueRepo{r}
			}}),
				nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		})

		It("getPlayQueue returns the loaded tracks", func() {
			resp, err := router.GetPlayQueue(newGetRequest().WithContext(ctx))

			Expect(err).ToNot(HaveOccurred())
			Expect(resp.PlayQueue.Entry).To(HaveLen(1))
		})

		It("getPlayQueueByIndex returns the loaded tracks", func() {
			resp, err := router.GetPlayQueueByIndex(newGetRequest().WithContext(ctx))

			Expect(err).ToNot(HaveOccurred())
			Expect(resp.PlayQueueByIndex.Entry).To(HaveLen(1))
		})
	})
})

type incompletePlayQueueRepo struct{ model.PlayQueueRepository }

func (r incompletePlayQueueRepo) RetrieveWithMediaFiles(ctx context.Context, userId string) (*model.PlayQueue, error) {
	pq, err := r.PlayQueueRepository.RetrieveWithMediaFiles(ctx, userId)
	if err != nil {
		return pq, err
	}
	return pq, fmt.Errorf("%w: chunk failed", model.ErrIncompleteQueue)
}

var _ = Describe("Play queue cross-device consistency", func() {
	const queueUserID = "queue-user"

	var (
		ctx    context.Context
		ds     model.DataStore
		router *Router
		user   model.User
	)

	BeforeEach(func() {
		ctx = request.WithUser(GinkgoT().Context(), model.User{ID: queueUserID, UserName: queueUserID})
		user = model.User{ID: queueUserID, UserName: queueUserID}
		ds = persistence.New(db.Db())
		putUsers(ctx, ds, user)
		persistencetest.PutMediaFiles(ctx, ds,
			model.MediaFile{ID: "phone-1", Path: "phone-1.mp3", Title: "Phone 1"},
			model.MediaFile{ID: "phone-2", Path: "phone-2.mp3", Title: "Phone 2"},
			model.MediaFile{ID: "phone-3", Path: "phone-3.mp3", Title: "Phone 3"},
			model.MediaFile{ID: "computer-1", Path: "computer-1.mp3", Title: "Computer 1"},
			model.MediaFile{ID: "computer-2", Path: "computer-2.mp3", Title: "Computer 2"},
			model.MediaFile{ID: "keep-1", Path: "keep-1.mp3", Title: "Keep 1"},
			model.MediaFile{ID: "keep-2", Path: "keep-2.mp3", Title: "Keep 2"},
		)
		router = New(ds, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	})

	queueRequest := func(client string, query url.Values) *http.Request {
		req := newGetRequest(query.Encode())
		reqCtx := request.WithClient(request.WithUser(req.Context(), user), client)
		return req.WithContext(reqCtx)
	}

	getQueue := func(client string) *responses.PlayQueue {
		req := queueRequest(client, url.Values{})
		resp, err := router.GetPlayQueue(req)
		Expect(err).ToNot(HaveOccurred())
		Expect(resp.PlayQueue).ToNot(BeNil())
		return resp.PlayQueue
	}

	It("lets the later device replace the whole account queue and record that device", func() {
		phoneQuery := url.Values{}
		for _, id := range []string{"phone-1", "phone-2", "phone-3"} {
			phoneQuery.Add("id", id)
		}
		phoneQuery.Set("current", "phone-2")
		phoneQuery.Set("position", "1000")
		phoneResp, err := router.SavePlayQueue(queueRequest("phone", phoneQuery))
		Expect(err).ToNot(HaveOccurred())
		Expect(phoneResp.Status).To(Equal(responses.StatusOK))

		phoneQueue := getQueue("phone")
		Expect(phoneQueue.Entry).To(HaveLen(3))
		Expect(phoneQueue.Current).To(Equal("phone-2"))
		Expect(phoneQueue.Position).To(Equal(int64(1000)))
		Expect(phoneQueue.ChangedBy).To(Equal("phone"))

		computerQuery := url.Values{}
		computerQuery.Add("id", "computer-1")
		computerQuery.Add("id", "computer-2")
		computerQuery.Set("current", "computer-2")
		computerQuery.Set("position", "2000")
		computerResp, err := router.SavePlayQueue(queueRequest("computer", computerQuery))
		Expect(err).ToNot(HaveOccurred())
		Expect(computerResp.Status).To(Equal(responses.StatusOK))

		computerQueue := getQueue("computer")
		Expect(computerQueue.Entry).To(HaveLen(2))
		Expect(computerQueue.Entry[0].Id).To(Equal("computer-1"))
		Expect(computerQueue.Entry[1].Id).To(Equal("computer-2"))
		Expect(computerQueue.Current).To(Equal("computer-2"))
		Expect(computerQueue.Position).To(Equal(int64(2000)))
		Expect(computerQueue.ChangedBy).To(Equal("computer"))
	})

	It("filters deleted tracks without an error and keeps the remaining order and current position consistent", func() {
		query := url.Values{}
		for _, id := range []string{"gone-1", "keep-1", "gone-2", "keep-2", "gone-3"} {
			query.Add("id", id)
		}
		query.Set("current", "gone-2")
		query.Set("position", "3000")
		_, err := router.SavePlayQueue(queueRequest("phone", query))
		Expect(err).ToNot(HaveOccurred())

		queue := getQueue("phone")
		Expect(queue.Entry).To(HaveLen(2))
		Expect(queue.Entry[0].Id).To(Equal("keep-1"))
		Expect(queue.Entry[1].Id).To(Equal("keep-2"))
		Expect(queue.Current).To(Equal("keep-2"))
		Expect(queue.Position).To(Equal(int64(0)))
		Expect(queue.ChangedBy).To(Equal("phone"))
	})

	DescribeTable("clamps a negative playback position to zero",
		func(byIndex bool) {
			query := url.Values{}
			query.Add("id", "keep-1")
			query.Set("position", "-5")

			var err error
			if byIndex {
				query.Set("currentIndex", "0")
				_, err = router.SavePlayQueueByIndex(queueRequest("phone", query))
			} else {
				query.Set("current", "keep-1")
				_, err = router.SavePlayQueue(queueRequest("phone", query))
			}
			Expect(err).ToNot(HaveOccurred())

			stored, err := ds.PlayQueue().Retrieve(ctx, queueUserID)
			Expect(err).ToNot(HaveOccurred())
			Expect(stored.Position).To(Equal(int64(0)))
		},
		Entry("savePlayQueue", false),
		Entry("savePlayQueueByIndex", true),
	)

	It("saves a five-thousand-track queue in under three seconds", func() {
		query := url.Values{}
		for i := range 5000 {
			query.Add("id", fmt.Sprintf("performance-%05d", i))
		}
		query.Set("current", fmt.Sprintf("performance-%05d", 4999))
		query.Set("position", "12345")

		start := time.Now()
		_, err := router.SavePlayQueue(queueRequest("computer", query))
		elapsed := time.Since(start)
		Expect(err).ToNot(HaveOccurred())
		Expect(elapsed).To(BeNumerically("<", 3*time.Second))

		stored, err := ds.PlayQueue().Retrieve(ctx, queueUserID)
		Expect(err).ToNot(HaveOccurred())
		Expect(stored.Items).To(HaveLen(5000))
		Expect(stored.Current).To(Equal(4999))
		Expect(stored.Position).To(Equal(int64(12345)))
		Expect(stored.ChangedBy).To(Equal("computer"))
	})
})
