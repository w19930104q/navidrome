package scanner

import (
	"context"
	"errors"
	"sync/atomic"

	ppl "github.com/google/go-pipeline/pkg/pipeline"
	"github.com/navidrome/navidrome/model"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

type mockPhase struct {
	num           int
	produceFunc   func() ppl.Producer[int]
	stagesFunc    func() []ppl.Stage[int]
	finalizeFunc  func(error) error
	descriptionFn func() string
}

func (m *mockPhase) producer() ppl.Producer[int] {
	return m.produceFunc()
}

func (m *mockPhase) stages() []ppl.Stage[int] {
	return m.stagesFunc()
}

func (m *mockPhase) finalize(err error) error {
	return m.finalizeFunc(err)
}

func (m *mockPhase) description() string {
	return m.descriptionFn()
}

var _ = Describe("runPhase", func() {
	var (
		ctx      context.Context
		phaseNum int
		phase    *mockPhase
		sum      atomic.Int32
	)

	BeforeEach(func() {
		ctx = GinkgoT().Context()
		sum.Store(0)
		phaseNum = 1
		phase = &mockPhase{
			num: 3,
			produceFunc: func() ppl.Producer[int] {
				return ppl.NewProducer(func(put func(int)) error {
					for i := 1; i <= phase.num; i++ {
						put(i)
					}
					return nil
				})
			},
			stagesFunc: func() []ppl.Stage[int] {
				return []ppl.Stage[int]{ppl.NewStage(func(i int) (int, error) {
					sum.Add(int32(i))
					return i, nil
				})}
			},
			finalizeFunc: func(err error) error {
				return err
			},
			descriptionFn: func() string {
				return "Mock Phase"
			},
		}
	})

	It("should run the phase successfully", func() {
		err := runPhase(ctx, phaseNum, phase)()
		Expect(err).ToNot(HaveOccurred())
		Expect(sum.Load()).To(Equal(int32(1 * 2 * 3)))
	})

	It("should log an error if the phase fails", func() {
		phase.finalizeFunc = func(err error) error {
			return errors.New("finalize error")
		}
		err := runPhase(ctx, phaseNum, phase)()
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("finalize error"))
	})

	It("should count the tasks", func() {
		counter, countStageFn := countTasks[int]()
		phase.stagesFunc = func() []ppl.Stage[int] {
			return []ppl.Stage[int]{ppl.NewStage(countStageFn, ppl.Name("count tasks"))}
		}
		err := runPhase(ctx, phaseNum, phase)()
		Expect(err).ToNot(HaveOccurred())
		Expect(counter.Load()).To(Equal(int64(3)))
	})
})

type evaluatePlaylistRepo struct {
	model.PlaylistRepository
	evaluated []string
	err       error
}

func (r *evaluatePlaylistRepo) Evaluate(_ context.Context, id string) error {
	r.evaluated = append(r.evaluated, id)
	return r.err
}

type evaluateDataStore struct {
	model.DataStore
	playlist model.PlaylistRepository
}

func (s *evaluateDataStore) Playlist() model.PlaylistRepository { return s.playlist }

var _ = Describe("runEvaluateSmartPlaylists", func() {
	var ctx context.Context
	var repo *evaluatePlaylistRepo
	var scanner *scannerImpl
	var state *scanState

	BeforeEach(func() {
		ctx = GinkgoT().Context()
		repo = &evaluatePlaylistRepo{}
		scanner = &scannerImpl{ds: &evaluateDataStore{playlist: repo}}
		state = &scanState{}
	})

	It("evaluates queued playlists in a stable order", func() {
		state.queueSmartPlaylist("p2")
		state.queueSmartPlaylist("p1")
		state.queueSmartPlaylist("p1")

		Expect(scanner.runEvaluateSmartPlaylists(ctx, state)()).To(Succeed())
		Expect(repo.evaluated).To(Equal([]string{"p1", "p2"}))
	})

	It("continues the scan when one evaluation fails", func() {
		repo.err = errors.New("evaluation failed")
		state.queueSmartPlaylist("p1")

		Expect(scanner.runEvaluateSmartPlaylists(ctx, state)()).To(Succeed())
		Expect(repo.evaluated).To(Equal([]string{"p1"}))
	})
})
