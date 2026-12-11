package persistence

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	. "github.com/navidrome/navidrome/db/sqlb"
	"github.com/navidrome/navidrome/log"
	"github.com/navidrome/navidrome/model"
	"github.com/navidrome/navidrome/model/request"
	"github.com/navidrome/navidrome/utils/slice"
	"golang.org/x/text/unicode/norm"
)

// Evaluate refreshes a smart playlist as its owner. Scanner calls it after a scan so new and
// changed playlists are populated without waiting for a client to open them.
func (r *playlistRepository) Evaluate(ctx context.Context, id string) error {
	res, err := r.queryOne[dbPlaylist](ctx, r.selectPlaylist(ctx).Where(Eq{"playlist.id": id}))
	if err != nil {
		return err
	}
	pls := res.Playlist
	ownerCtx, err := r.ownerContext(ctx, pls.OwnerID)
	if err != nil {
		return err
	}
	// The scan explicitly asks for evaluation; the TTL gate governs ordinary reads.
	pls.EvaluatedAt = nil
	if !r.refreshSmartPlaylist(ownerCtx, &pls) {
		return fmt.Errorf("evaluating smart playlist %s", id)
	}
	return nil
}

// PlaylistRepository methods to handle smart playlists, which are defined by criteria and automatically populated
// based on their rules. The main method is refreshSmartPlaylist, which evaluates the criteria and updates the playlist
// tracks accordingly. It also handles refreshing dependent playlists when a smart playlist references other playlists
// in its criteria. To optimize performance, it only refreshes when necessary based on the last evaluated time and
// configured refresh delay.

// refreshSmartPlaylist evaluates the criteria of a smart playlist and updates its tracks accordingly.
func (r *playlistRepository) refreshSmartPlaylist(ctx context.Context, pls *model.Playlist) bool {
	return r.refreshSmartPlaylistTree(ctx, pls, map[string]struct{}{})
}

// refreshSmartPlaylistTree uses the visited set to stop playlists that reference each other from
// recursing forever.
func (r *playlistRepository) refreshSmartPlaylistTree(ctx context.Context, pls *model.Playlist, visited map[string]struct{}) bool {
	if _, seen := visited[pls.ID]; seen {
		log.Trace(ctx, "Skipping already visited smart playlist", "playlist", pls.Name, "id", pls.ID)
		return false
	}
	visited[pls.ID] = struct{}{}

	usr := loggedUser(ctx)
	if !r.shouldRefreshSmartPlaylist(ctx, pls, usr) {
		return false
	}

	log.Debug(ctx, "Refreshing smart playlist", "playlist", pls.Name, "id", pls.ID)
	start := time.Now()

	rulesSQL := newSmartPlaylistCriteria(*pls.NormalizedRules(), withSmartPlaylistOwner(*usr))

	if !r.refreshChildPlaylists(ctx, pls, rulesSQL, visited) {
		return false
	}

	if err := r.resolvePercentageLimit(ctx, pls, &rulesSQL, usr.ID); err != nil {
		return false
	}

	sq, err := r.addCriteria(r.buildSmartPlaylistQuery(ctx, rulesSQL, usr.ID), rulesSQL)
	if err != nil {
		log.Error(ctx, "Error building smart playlist criteria", "playlist", pls.Name, "id", pls.ID, err)
		return false
	}

	// Evaluate the rules as a read before taking the write transaction. WAL lets readers use the
	// old snapshot while this query runs, and the replacement below holds the write lock briefly.
	ids, err := sq.Column[string](ctx, r.db)
	if err != nil {
		log.Error(ctx, "Error evaluating smart playlist criteria", "playlist", pls.Name, "id", pls.ID, err)
		return false
	}

	err = InTx(ctx, r.db, func(tx DBTX) error {
		return r.replaceSmartPlaylistTracks(ctx, tx, pls, ids)
	})
	if err != nil {
		log.Error(ctx, "Error refreshing smart playlist tracks", "playlist", pls.Name, "id", pls.ID, err)
		return false
	}

	log.Debug(ctx, "Refreshed playlist", "playlist", pls.Name, "id", pls.ID, "numTracks", pls.SongCount, "elapsed", time.Since(start))
	return true
}

// replaceSmartPlaylistTracks atomically replaces the stored snapshot with the ordered ids produced
// by the criteria query. The JSON array preserves query order and json_each supplies 1-based positions.
func (r *playlistRepository) replaceSmartPlaylistTracks(ctx context.Context, db DBTX, pls *model.Playlist, ids []string) error {
	if _, err := ExecWith(ctx, db, Delete("playlist_tracks").Where(Eq{"playlist_id": pls.ID})); err != nil {
		return err
	}
	if len(ids) > 0 {
		idsJSON, err := json.Marshal(ids)
		if err != nil {
			return err
		}
		insert := Expr(
			"INSERT INTO playlist_tracks (id, playlist_id, media_file_id) SELECT key + 1, ?, value FROM json_each(?)",
			pls.ID, string(idsJSON),
		)
		if _, err := ExecWith(ctx, db, insert); err != nil {
			return err
		}
	}
	if err := refreshPlaylistCounters(ctx, db, pls); err != nil {
		return err
	}
	// Reuse the stamp refreshCounters just wrote, so evaluated_at and updated_at agree.
	now := pls.UpdatedAt
	if _, err := ExecWith(ctx, db, Update(r.tableName).Set("evaluated_at", now).Where(Eq{"id": pls.ID})); err != nil {
		return err
	}
	pls.EvaluatedAt = &now
	return nil
}

// ownerContext scopes evaluation to the playlist owner so library access and annotations match
// the rules even when the scan or another user starts the refresh.
func (r *playlistRepository) ownerContext(ctx context.Context, userID string) (context.Context, error) {
	owner, err := r.user.Get(ctx, userID)
	if err != nil {
		return nil, fmt.Errorf("loading playlist owner %q: %w", userID, err)
	}
	if owner == nil {
		return nil, fmt.Errorf("playlist owner %q not found", userID)
	}
	return request.WithUser(ctx, *owner), nil
}

// shouldRefreshSmartPlaylist determines if a smart playlist needs to be refreshed based on its type, last evaluated
// time, and ownership.
func (r *playlistRepository) shouldRefreshSmartPlaylist(ctx context.Context, pls *model.Playlist, usr *model.User) bool {
	if !pls.IsSmartPlaylist() {
		return false
	}
	if pls.EvaluatedAt != nil && time.Since(*pls.EvaluatedAt) < pls.RefreshDelay() {
		return false
	}
	if pls.OwnerID != usr.ID {
		log.Trace(ctx, "Not refreshing smart playlist from other user", "playlist", pls.Name, "id", pls.ID)
		return false
	}
	return true
}

// refreshChildPlaylists handles refreshing any child playlists that are referenced in the smart playlist criteria.
// Returns false if child playlists could not be loaded (DB error), signaling the parent refresh should abort.
func (r *playlistRepository) refreshChildPlaylists(ctx context.Context, pls *model.Playlist, rulesSQL smartPlaylistCriteria, visited map[string]struct{}) bool {
	childPlaylistIds := rulesSQL.ChildPlaylistIds()
	childPlaylistPaths := rulesSQL.ChildPlaylistPaths()
	if len(childPlaylistIds) == 0 && len(childPlaylistPaths) == 0 {
		return true
	}

	var conditions Or
	if len(childPlaylistIds) > 0 {
		conditions = append(conditions, Eq{"playlist.id": childPlaylistIds})
	}
	if len(childPlaylistPaths) > 0 {
		lookupPaths := slices.Concat(slice.Map(childPlaylistPaths, pathVariants)...)
		conditions = append(conditions, Eq{"playlist.path": lookupPaths})
	}

	childPlaylists, err := r.GetAll(ctx, model.QueryOptions{Filters: conditions})
	if err != nil {
		log.Error(ctx, "Error loading child playlists for smart playlist refresh", "playlist", pls.Name, "id", pls.ID, "childIds", childPlaylistIds, "childPaths", childPlaylistPaths, err)
		return false
	}

	found := make(map[string]struct{}, len(childPlaylists)*2)
	for i := range childPlaylists {
		found[childPlaylists[i].ID] = struct{}{}
		if childPlaylists[i].Path != "" {
			found[norm.NFC.String(childPlaylists[i].Path)] = struct{}{}
		}
		r.refreshSmartPlaylistTree(ctx, &childPlaylists[i], visited)
	}
	for _, id := range childPlaylistIds {
		if _, ok := found[id]; !ok {
			log.Warn(ctx, "Referenced playlist is not accessible to smart playlist owner", "playlist", pls.Name, "id", pls.ID, "childId", id, "ownerId", pls.OwnerID)
		}
	}

	for _, path := range childPlaylistPaths {
		if _, ok := found[norm.NFC.String(path)]; !ok {
			log.Warn(ctx, "Referenced playlist is not accessible to smart playlist owner", "playlist", pls.Name, "id", pls.ID, "path", path, "ownerId", pls.OwnerID)
		}
	}
	return true
}

// resolvePercentageLimit calculates the actual limit for a smart playlist criteria that uses a percentage-based limit.
func (r *playlistRepository) resolvePercentageLimit(ctx context.Context, pls *model.Playlist, rulesSQL *smartPlaylistCriteria, userID string) error {
	if !rulesSQL.IsPercentageLimit() {
		return nil
	}

	countSq := Select("count(*) as count").From("media_file")
	countSq = rulesSQL.applyExpressionJoins(countSq, userID)
	countSq = r.applyLibraryFilter(ctx, countSq, "media_file")

	cond, err := rulesSQL.where()
	if err != nil {
		log.Error(ctx, "Error building smart playlist criteria", "playlist", pls.Name, "id", pls.ID, err)
		return err
	}
	countSq = countSq.Where(cond)

	matching, err := r.queryValue[int64](ctx, countSq)
	if err != nil {
		log.Error(ctx, "Error counting matching tracks for percentage limit", "playlist", pls.Name, "id", pls.ID, err)
		return err
	}

	rulesSQL.ResolveLimit(matching)
	log.Debug(ctx, "Resolved percentage limit", "playlist", pls.Name, "percent", rulesSQL.LimitPercent, "totalMatching", matching, "resolvedLimit", rulesSQL.Limit)
	return nil
}

// buildSmartPlaylistQuery constructs the ordered id query for the criteria, including the joins
// its fields require and library filtering. addCriteria applies WHERE, LIMIT/OFFSET and ORDER BY.
func (r *playlistRepository) buildSmartPlaylistQuery(ctx context.Context, rulesSQL smartPlaylistCriteria, userID string) SelectBuilder {
	sq := Select("media_file.id").From("media_file")
	sq = rulesSQL.applyRequiredJoins(sq, userID)
	sq = r.applyLibraryFilter(ctx, sq, "media_file")
	return sq
}

// addCriteria applies the where conditions, limit, offset, and order by clauses to the SQL query based on the
// smart playlist criteria.
func (r *playlistRepository) addCriteria(sql SelectBuilder, cSQL smartPlaylistCriteria) (SelectBuilder, error) {
	cond, err := cSQL.where()
	if err != nil {
		return sql, err
	}
	sql = sql.Where(cond)
	if cSQL.Limit > 0 {
		sql = sql.Limit(uint64(cSQL.Limit)).Offset(uint64(cSQL.Offset))
	}
	if order := cSQL.orderBy(); order != "" {
		sql = sql.OrderBy(order)
	}
	return sql, nil
}
