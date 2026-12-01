package main

import (
	"context"
	"time"

	"github.com/knadh/listmonk/internal/core"
	"github.com/knadh/listmonk/internal/subimporter"
	"github.com/knadh/listmonk/internal/substore"
	"github.com/knadh/listmonk/models"
)

func openSubscribers() *substore.Store {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s, err := substore.Open(ctx, ko.String("mongo.uri"), ko.String("mongo.database"))
	if err != nil {
		lo.Fatalf("opening subscriber store: %v", err)
	}
	return s
}

func importSubscriber(co *core.Core, sub models.Subscriber, opt subimporter.SessionOpt) error {
	ctx := context.Background()
	write := substore.WriteOptions{Import: true}
	var lists []int
	if opt.Mode == subimporter.ModeBlocklist {
		sub.Status = models.SubscriberStatusBlockListed
	} else {
		lists = opt.ListIDs
		write.SubscriptionStatus = opt.SubStatus
		write.OverwriteProfile = opt.OverwriteUserInfo
		write.OverwriteStatus = opt.OverwriteSubStatus
	}
	id, listIDs, err := co.SaveImportedSubscriber(ctx, sub, lists, write)
	if err != nil || opt.Mode != subimporter.ModeSubscribe {
		return err
	}
	return legacyImportMembership(ctx, db, id, listIDs, opt.SubStatus)
}
