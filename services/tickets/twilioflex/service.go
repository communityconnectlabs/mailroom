package twilioflex

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/pkg/errors"

	"github.com/nyaruka/gocommon/httpx"
	"github.com/nyaruka/gocommon/jsonx"
	"github.com/nyaruka/goflow/flows"
	"github.com/nyaruka/goflow/utils"
	"github.com/nyaruka/mailroom/core/models"
	"github.com/nyaruka/mailroom/runtime"
	"github.com/nyaruka/mailroom/services/tickets"
)

const (
	typeTwilioFlex              = "twilioflex"
	configurationAuthToken      = "auth_token"
	configurationAccountSid     = "account_sid"
	configurationChatServiceSid = "chat_service_sid"
	configurationWorkspaceSid   = "workspace_sid"
	configurationWorkflowSid    = "workflow_sid"
	configurationFlexFlowSid    = "flex_flow_sid"
)

var db *sqlx.DB
var lock = &sync.Mutex{}

func initDB(dbURL string) error {
	if db == nil {
		lock.Lock()
		defer lock.Unlock()
		newDB, err := sqlx.Open("postgres", dbURL)
		if err != nil {
			return errors.Wrapf(err, "unable to open database connection")
		}
		SetDB(newDB)
	}
	return nil
}

func SetDB(newDB *sqlx.DB) {
	db = newDB
}

func init() {
	models.RegisterTicketService(typeTwilioFlex, NewService)
}

type service struct {
	rtConfig *runtime.Config
	client   *Client
	ticketer *flows.Ticketer
	redactor utils.Redactor
}

// NewService creates a new Twilio Flex ticket service using Conversations + Interactions.
func NewService(rtCfg *runtime.Config, httpClient *http.Client, httpRetries *httpx.RetryConfig, ticketer *flows.Ticketer, config map[string]string) (models.TicketService, error) {
	authToken := config[configurationAuthToken]
	accountSid := config[configurationAccountSid]
	chatServiceSid := config[configurationChatServiceSid]
	workspaceSid := config[configurationWorkspaceSid]
	workflowSid := config[configurationWorkflowSid]
	flexFlowSid := config[configurationFlexFlowSid]

	// workflow_sid is required to open new tickets (Interactions), but optional when
	// loading the ticketer for webhook handling so existing configs keep working.
	if authToken != "" && accountSid != "" && chatServiceSid != "" && workspaceSid != "" {
		if err := initDB(rtCfg.DB); err != nil {
			return nil, err
		}

		return &service{
			client:   NewClient(httpClient, httpRetries, authToken, accountSid, chatServiceSid, workspaceSid, workflowSid, flexFlowSid),
			ticketer: ticketer,
			redactor: utils.NewRedactor(flows.RedactionMask, authToken, accountSid, chatServiceSid, workspaceSid, workflowSid),
			rtConfig: rtCfg,
		}, nil
	}

	return nil, errors.New("missing auth_token or account_sid or chat_service_sid or workspace_sid in twilio flex config")
}

// Open opens a ticket by creating a Conversation, webhook, history, and Flex Interaction.
func (s *service) Open(session flows.Session, topic *flows.Topic, body string, assignee *flows.User, logHTTP flows.HTTPLogCallback) (*flows.Ticket, error) {
	if s.client.workflowSid == "" {
		return nil, errors.New("missing workflow_sid in twilio flex config")
	}

	ticket := flows.OpenTicket(s.ticketer, topic, body, assignee)
	contact := session.Contact()
	identity := fmt.Sprint(contact.ID())
	// Prefer contact name; fall back to URN (or contact id when org redacts URNs)
	friendlyName := tickets.GetContactDisplay(session.Environment(), contact)

	conversation, trace, err := s.client.CreateConversation(&CreateConversationParams{
		FriendlyName: friendlyName,
	})
	if trace != nil {
		logHTTP(flows.NewHTTPLog(trace, flows.HTTPStatusFromCode, s.redactor))
	}
	if err != nil {
		return nil, errors.Wrap(err, "failed to create twilio conversation")
	}

	_, trace, err = s.client.CreateParticipant(conversation.Sid, &CreateParticipantParams{
		Identity: identity,
	})
	if trace != nil {
		logHTTP(flows.NewHTTPLog(trace, flows.HTTPStatusFromCode, s.redactor))
	}
	if err != nil {
		return nil, errors.Wrap(err, "failed to create twilio conversation participant")
	}

	callbackURL := fmt.Sprintf(
		"https://%s/mr/tickets/types/twilioflex/event_callback/%s/%s",
		s.rtConfig.Domain,
		s.ticketer.UUID(),
		ticket.UUID(),
	)

	_, trace, err = s.client.CreateConversationWebhook(conversation.Sid, &CreateConversationWebhookParams{
		Target:               "webhook",
		ConfigurationUrl:     callbackURL,
		ConfigurationMethod:  "POST",
		ConfigurationFilters: []string{"onMessageAdded", "onConversationStateUpdated"},
	})
	if trace != nil {
		logHTTP(flows.NewHTTPLog(trace, flows.HTTPStatusFromCode, s.redactor))
	}
	if err != nil {
		return nil, errors.Wrap(err, "failed to create conversation webhook")
	}

	// get messages for history
	after := session.Runs()[0].CreatedOn()
	cx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	msgs, err := models.SelectContactMessages(cx, db, int(contact.ID()), after)
	if err != nil {
		return nil, errors.Wrap(err, "failed to get history messages")
	}

	// send history (without X-Twilio-Webhook-Enabled so these do not echo back)
	for _, msg := range msgs {
		m := &CreateConversationMessageParams{
			Body:        msg.Text(),
			DateCreated: msg.CreatedOn().Format(time.RFC3339),
		}
		if msg.Direction() == "I" {
			m.Author = identity
		} else {
			m.Author = "Bot"
		}
		_, trace, err = s.client.CreateMessage(conversation.Sid, m)
		if trace != nil {
			logHTTP(flows.NewHTTPLog(trace, flows.HTTPStatusFromCode, s.redactor))
		}
		if err != nil {
			return nil, errors.Wrap(err, "error calling Twilio")
		}
	}

	taskAttributes := map[string]interface{}{
		"from": identity,
		"name": friendlyName,
	}

	extra := &struct {
		Department   string                 `json:"department"`
		CustomFields map[string]interface{} `json:"custom_fields"`
	}{}
	if err := jsonx.Unmarshal([]byte(body), extra); err == nil {
		if extra.Department != "" {
			taskAttributes["department"] = extra.Department
		}
		if extra.CustomFields != nil {
			taskAttributes["custom_fields"] = extra.CustomFields
		}
	}

	// Flex agent closes fire onChannelStatusUpdated on the Interaction webhook, not only
	// Conversations onConversationStateUpdated. Register a per-ticket Interaction webhook.
	config, trace, err := s.client.FetchConfiguration()
	if trace != nil {
		logHTTP(flows.NewHTTPLog(trace, flows.HTTPStatusFromCode, s.redactor))
	}
	if err != nil {
		return nil, errors.Wrap(err, "failed to fetch twilio flex configuration")
	}
	if config.FlexInstanceSid == "" {
		return nil, errors.New("twilio flex configuration missing flex_instance_sid")
	}

	interactionWebhook, trace, err := s.client.CreateInteractionWebhook(config.FlexInstanceSid, &CreateInteractionWebhookParams{
		Type:          "interaction",
		WebhookUrl:    callbackURL,
		WebhookMethod: "POST",
		WebhookEvents: []string{"onChannelStatusUpdated"},
		FriendlyName:  fmt.Sprintf("mailroom-ticket-%s", ticket.UUID()),
	})
	if trace != nil {
		logHTTP(flows.NewHTTPLog(trace, flows.HTTPStatusFromCode, s.redactor))
	}
	if err != nil {
		return nil, errors.Wrap(err, "failed to create twilio flex interaction webhook")
	}
	if interactionWebhook.Ttid == "" {
		return nil, errors.New("twilio flex interaction webhook response missing ttid")
	}

	interaction, trace, err := s.client.CreateInteraction(&CreateInteractionParams{
		Channel: InteractionChannelParams{
			Type:        "chat",
			InitiatedBy: "customer",
			Properties: map[string]interface{}{
				"media_channel_sid": conversation.Sid,
			},
		},
		Routing: InteractionRoutingParams{
			Properties: InteractionRoutingProperties{
				WorkspaceSid:          s.client.workspaceSid,
				WorkflowSid:           s.client.workflowSid,
				TaskChannelUniqueName: "chat",
				Attributes:            taskAttributes,
			},
		},
		WebhookTtids: []string{interactionWebhook.Ttid},
	})
	if trace != nil {
		logHTTP(flows.NewHTTPLog(trace, flows.HTTPStatusFromCode, s.redactor))
	}
	if err != nil {
		return nil, errors.Wrap(err, "failed to create twilio flex interaction")
	}

	interactionChannelSid := InteractionChannelSidFromResponse(interaction)
	if interaction.Sid == "" || interactionChannelSid == "" {
		return nil, errors.New("twilio flex interaction response missing interaction or channel sid")
	}

	ticket.SetExternalID(FormatExternalID(conversation.Sid, interaction.Sid, interactionChannelSid))
	return ticket, nil
}

func (s *service) Forward(ticket *models.Ticket, msgUUID flows.MsgUUID, text string, attachments []utils.Attachment, logHTTP flows.HTTPLogCallback) error {
	identity := fmt.Sprint(ticket.ContactID())
	conversationSid, _, _ := ParseExternalID(string(ticket.ExternalID()))

	// Download every attachment first so a later download failure does not leave a partial reply.
	mediaParams := make([]CreateMediaParams, 0, len(attachments))
	for _, attachment := range attachments {
		attURL := attachment.URL()
		req, err := http.NewRequest("GET", attURL, nil)
		if err != nil {
			return err
		}
		resp, err := httpx.DoTrace(s.client.httpClient, req, s.client.httpRetries, nil, -1)
		if err != nil {
			return err
		}

		parsedURL, err := url.Parse(attURL)
		if err != nil {
			return err
		}

		mediaParams = append(mediaParams, CreateMediaParams{
			FileName: path.Base(parsedURL.Path),
			Media:    resp.ResponseBody,
			Author:   identity,
		})
	}

	for i := range mediaParams {
		media, trace, err := s.client.CreateMedia(&mediaParams[i])
		if err != nil {
			return err
		}
		logHTTP(flows.NewHTTPLog(trace, flows.HTTPStatusFromCode, s.redactor))

		_, trace, err = s.client.CreateMessage(conversationSid, &CreateConversationMessageParams{
			Author:   identity,
			MediaSid: media.Sid,
		})
		if trace != nil {
			logHTTP(flows.NewHTTPLog(trace, flows.HTTPStatusFromCode, s.redactor))
		}
		if err != nil {
			return errors.Wrap(err, "error calling Twilio")
		}
	}

	if strings.TrimSpace(text) != "" {
		_, trace, err := s.client.CreateMessage(conversationSid, &CreateConversationMessageParams{
			Author: identity,
			Body:   text,
		})
		if trace != nil {
			logHTTP(flows.NewHTTPLog(trace, flows.HTTPStatusFromCode, s.redactor))
		}
		if err != nil {
			return errors.Wrap(err, "error calling Twilio")
		}
	}

	return nil
}

func (s *service) Close(tickets []*models.Ticket, logHTTP flows.HTTPLogCallback) error {
	for _, t := range tickets {
		_, interactionSid, channelSid := ParseExternalID(string(t.ExternalID()))
		// Legacy tickets stored only a channel/conversation SID; Interaction close is unavailable.
		if interactionSid == "" || channelSid == "" {
			continue
		}

		_, trace, err := s.client.CloseInteractionChannel(interactionSid, channelSid)
		if trace != nil {
			logHTTP(flows.NewHTTPLog(trace, flows.HTTPStatusFromCode, s.redactor))
		}
		if err != nil {
			return errors.Wrap(err, "error calling Twilio API")
		}
	}
	return nil
}

func (s *service) Reopen(tickets []*models.Ticket, logHTTP flows.HTTPLogCallback) error {
	return errors.New("Twilio Flex ticket type doesn't support reopening")
}
