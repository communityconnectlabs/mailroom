package twilioflex

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi"
	"github.com/nyaruka/gocommon/uuids"
	"github.com/nyaruka/goflow/assets"
	"github.com/nyaruka/goflow/flows"
	"github.com/nyaruka/mailroom/core/models"
	"github.com/nyaruka/mailroom/runtime"
	"github.com/nyaruka/mailroom/services/tickets"
	"github.com/nyaruka/mailroom/web"
	"github.com/pkg/errors"
)

func init() {
	base := "/mr/tickets/types/twilioflex"
	web.RegisterJSONRoute(http.MethodPost, base+"/event_callback/{ticketer:[a-f0-9\\-]+}/{ticket:[a-f0-9\\-]+}", web.WithHTTPLogs(handleEventCallback))
}

type eventCallbackRequest struct {
	EventType        string     `form:"EventType"`
	InstanceSid      string     `form:"InstanceSid"`
	Attributes       string     `form:"Attributes"`
	DateCreated      *time.Time `form:"DateCreated"`
	Index            int        `form:"Index"`
	From             string     `form:"From"`
	Author           string     `form:"Author"`
	MessageSid       string     `form:"MessageSid"`
	AccountSid       string     `form:"AccountSid"`
	Source           string     `form:"Source"`
	ChannelSid       string     `form:"ChannelSid"`
	ConversationSid  string     `form:"ConversationSid"`
	ClientIdentity   string     `form:"ClientIdentity"`
	RetryCount       int        `form:"RetryCount"`
	WebhookType      string     `form:"WebhookType"`
	Body             string     `form:"Body"`
	WebhookSid       string     `form:"WebhookSid"`
	Media            string     `form:"Media"` // JSON array of media objects from Conversations webhooks
	MediaSid         string     `form:"MediaSid"`
	MediaSize        string     `form:"MediaSize"`
	MediaContentType string     `form:"MediaContentType"`
	MediaFilename    string     `form:"MediaFilename"`
	StateFrom        string     `form:"StateFrom"`
	StateTo          string     `form:"StateTo"`
	// Flex Interaction webhook fields (onChannelStatusUpdated)
	InteractionSid  string `form:"InteractionSid"`
	ChannelStatus   string `form:"ChannelStatus"`
	MediaChannelSid string `form:"MediaChannelSid"`
}

type callbackMedia struct {
	Sid         string `json:"Sid"`
	SidAlt      string `json:"sid"`
	ContentType string `json:"ContentType"`
	Filename    string `json:"Filename"`
	Size        int    `json:"Size"`
}

func (m callbackMedia) sid() string {
	if m.Sid != "" {
		return m.Sid
	}
	return m.SidAlt
}

func handleEventCallback(ctx context.Context, rt *runtime.Runtime, r *http.Request, l *models.HTTPLogger) (interface{}, int, error) {
	ticketerUUID := assets.TicketerUUID(chi.URLParam(r, "ticketer"))
	request := &eventCallbackRequest{}
	if err := web.DecodeAndValidateForm(request, r); err != nil {
		return errors.Wrapf(err, "error decoding form"), http.StatusBadRequest, nil
	}

	ticketer, _, err := tickets.FromTicketerUUID(ctx, rt, ticketerUUID, typeTwilioFlex)
	if err != nil {
		return errors.Errorf("no such ticketer %s", ticketerUUID), http.StatusNotFound, nil
	}

	accountSid := request.AccountSid
	if accountSid != ticketer.Config(configurationAccountSid) {
		return map[string]string{"status": "unauthorized"}, http.StatusUnauthorized, nil
	}

	ticketUUID := uuids.UUID(chi.URLParam(r, "ticket"))

	ticket, _, _, err := tickets.FromTicketUUID(ctx, rt, flows.TicketUUID(ticketUUID), typeTwilioFlex)
	if err != nil {
		return errors.Errorf("no such ticket %s", ticketUUID), http.StatusNotFound, nil
	}

	oa, err := models.GetOrgAssets(ctx, rt, ticket.OrgID())
	if err != nil {
		return err, http.StatusBadRequest, nil
	}

	switch request.EventType {
	case "onMessageAdded":
		author := request.Author
		if author == "" {
			author = request.From
		}
		// ignore messages authored by the contact (forwarded traffic / history echoes)
		if author == fmt.Sprint(ticket.ContactID()) {
			return map[string]string{"status": "ignored"}, http.StatusOK, nil
		}

		mediaSIDs := mediaSIDsFromCallback(request)
		files := make([]*tickets.File, 0, len(mediaSIDs))
		if len(mediaSIDs) > 0 {
			authToken := ticketer.Config(configurationAuthToken)
			accountSid := ticketer.Config(configurationAccountSid)
			chatServiceSid := ticketer.Config(configurationChatServiceSid)
			workspaceSid := ticketer.Config(configurationWorkspaceSid)
			workflowSid := ticketer.Config(configurationWorkflowSid)
			flexFlowSid := ticketer.Config(configurationFlexFlowSid)

			client := NewClient(http.DefaultClient, nil, authToken, accountSid, chatServiceSid, workspaceSid, workflowSid, flexFlowSid)

			for _, mediaSID := range mediaSIDs {
				mediaContent, _, err := client.FetchMedia(mediaSID)
				if err != nil {
					return err, http.StatusBadRequest, nil
				}
				file, err := tickets.FetchFile(mediaContent.Links.ContentDirectTemporary, nil)
				if err != nil {
					return errors.Wrapf(err, "error fetching ticket file '%s'", mediaContent.Links.ContentDirectTemporary), http.StatusBadRequest, nil
				}
				file.ContentType = mediaContent.ContentType
				files = append(files, file)
			}
		}

		_, err = tickets.SendReply(ctx, rt, ticket, request.Body, files)
		if err != nil {
			return err, http.StatusBadRequest, nil
		}
	case "onConversationStateUpdated":
		// Backup path: Conversation moved to inactive/closed (e.g. inactivity timer).
		if request.StateTo == "inactive" || request.StateTo == "closed" {
			err = tickets.Close(ctx, rt, oa, ticket, false, nil)
			if err != nil {
				return err, http.StatusBadRequest, nil
			}
		}
	case "onChannelStatusUpdated":
		// Primary Flex-side close: agent completes/closes the Interaction channel in Flex UI.
		if strings.EqualFold(request.ChannelStatus, "closed") {
			err = tickets.Close(ctx, rt, oa, ticket, false, nil)
			if err != nil {
				return err, http.StatusBadRequest, nil
			}
		}
	}
	return map[string]string{"status": "handled"}, http.StatusOK, nil
}

// mediaSIDsFromCallback prefers the Conversations Media JSON array, with legacy MediaSid as fallback.
func mediaSIDsFromCallback(request *eventCallbackRequest) []string {
	sids := make([]string, 0)
	if request.Media != "" {
		var mediaItems []callbackMedia
		if err := json.Unmarshal([]byte(request.Media), &mediaItems); err == nil {
			for _, item := range mediaItems {
				if sid := item.sid(); sid != "" {
					sids = append(sids, sid)
				}
			}
		}
	}
	if len(sids) == 0 && request.MediaSid != "" {
		sids = append(sids, request.MediaSid)
	}
	return sids
}
