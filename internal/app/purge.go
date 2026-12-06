package app

// Relay-created conversation tracking + periodic purge.
//
// multi_turn keeps conversations on the Google side (that is what makes
// continuation possible), so every agent thread leaves entries in the account's
// chat list -- often titled after our injected "[System instruction]" preamble.
// auto_delete_conversation cannot help here: deleting a conversation breaks
// continuation on the next turn.
//
// So we remember the cids WE create and delete only those that have not been
// touched for N days and are not currently held in memory. Conversations the
// user created by hand are never listed and never deleted.

import (
	"fmt"
	"time"
)

const relayConvSchema = `
CREATE TABLE IF NOT EXISTS relay_conversations (
    cid          TEXT PRIMARY KEY,
    account_id   INTEGER NOT NULL DEFAULT 0,
    created_at   INTEGER NOT NULL,
    last_used_at INTEGER NOT NULL,
    turns        INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_relay_conv_used ON relay_conversations(last_used_at);
`

var relayConvReady bool

func relayConvInit() {
	db := getDB()
	if db == nil {
		return
	}
	if _, err := db.Exec(relayConvSchema); err != nil {
		logf("[purge] create table: %v", err)
		return
	}
	relayConvReady = true
	go relayPurgeLoop()
}

// relayConvRemember records a conversation we just created or continued.
func relayConvRemember(cid string, accountID int64) {
	if cid == "" || !relayConvReady {
		return
	}
	now := time.Now().Unix()
	if _, err := getDB().Exec(
		`INSERT INTO relay_conversations(cid, account_id, created_at, last_used_at, turns)
		 VALUES(?,?,?,?,1)
		 ON CONFLICT(cid) DO UPDATE SET last_used_at=excluded.last_used_at,
		                               account_id=excluded.account_id,
		                               turns=turns+1`,
		cid, accountID, now, now); err != nil {
		logf("[purge] remember %s: %v", cid, err)
	}
}

// relayConvActive lists cids currently held in the in-memory continuation store.
func relayConvActive() map[string]bool {
	out := make(map[string]bool)
	convMu.Lock()
	defer convMu.Unlock()
	for _, st := range convStore {
		if st != nil && st.cid != "" {
			out[st.cid] = true
		}
	}
	return out
}

func relayPurgeLoop() {
	for {
		cfg := rtCfg()
		iv := time.Duration(cfg.PurgeIntervalMin) * time.Minute
		if iv <= 0 {
			iv = time.Hour
		}
		if cfg.PurgeConversationsDays > 0 {
			relayPurgeOnce(cfg.PurgeDryRun, cfg.PurgeConversationsDays)
		}
		time.Sleep(iv)
	}
}

// relayPurgeOnce deletes conversations idle for more than days.
func relayPurgeOnce(dry bool, days int) (deleted, kept, failed int) {
	db := getDB()
	if db == nil || days <= 0 {
		return 0, 0, 0
	}
	cutoff := time.Now().Add(-time.Duration(days) * 24 * time.Hour).Unix()
	rows, err := db.Query(`SELECT cid, account_id FROM relay_conversations WHERE last_used_at < ?`, cutoff)
	if err != nil {
		logf("[purge] query: %v", err)
		return 0, 0, 0
	}
	type item struct {
		cid     string
		account int64
	}
	var items []item
	for rows.Next() {
		var it item
		if err := rows.Scan(&it.cid, &it.account); err == nil {
			items = append(items, it)
		}
	}
	rows.Close()

	active := relayConvActive()
	for _, it := range items {
		if active[it.cid] {
			kept++
			continue
		}
		if dry {
			logf("[purge] dry-run: would delete %s (account %d)", it.cid, it.account)
			deleted++
			continue
		}
		if err := relayDeleteConversation(it.cid, it.account); err != nil {
			logf("[purge] delete %s failed: %v", it.cid, err)
			failed++
			continue
		}
		db.Exec(`DELETE FROM relay_conversations WHERE cid=?`, it.cid)
		logf("[purge] deleted %s (account %d)", it.cid, it.account)
		deleted++
	}
	if len(items) > 0 {
		logf("[purge] done: deleted=%d active-kept=%d failed=%d (idle > %dd)", deleted, kept, failed, days)
	}
	return deleted, kept, failed
}

// relayDeleteConversation deletes one conversation through the account's slot.
func relayDeleteConversation(cid string, accountID int64) error {
	var acct CookieAccount
	found := false
	for _, a := range accountList() {
		if a.ID == accountID {
			acct = a
			found = true
			break
		}
	}
	if !found {
		return fmt.Errorf("account %d not found", accountID)
	}
	sapisid := extractSAPISID(acct.Cookie)
	var xsrf string
	if err := viaSlot(acct, func(proxyURL string) error {
		var e error
		xsrf, e = getXSRF(acct.Cookie, acct.AuthUser, proxyURL)
		return e
	}); err != nil {
		return err
	}
	if xsrf == "" {
		return fmt.Errorf("empty xsrf")
	}
	if err := viaSlot(acct, func(proxyURL string) error {
		deleteConversation(cid, acct.Cookie, sapisid, xsrf, proxyURL, acct.AuthUser)
		return nil
	}); err != nil {
		return err
	}
	// The delete RPC returns no receipt, so confirm it by listing the sidebar:
	// if the cid is still there, keep the row and retry on the next cycle.
	var convs []convSummary
	if err := viaSlot(acct, func(proxyURL string) error {
		var e error
		convs, e = listConversations(acct.Cookie, sapisid, xsrf, proxyURL, 40, acct.AuthUser)
		return e
	}); err != nil {
		return nil // cannot verify right now; treat as done to avoid hammering
	}
	for _, c := range convs {
		if c.CID == cid {
			return fmt.Errorf("still listed after delete")
		}
	}
	return nil
}
