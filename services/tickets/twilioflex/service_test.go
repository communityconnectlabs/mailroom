package twilioflex_test

import (
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/jmoiron/sqlx"
	"github.com/nyaruka/gocommon/dates"
	"github.com/nyaruka/gocommon/httpx"
	"github.com/nyaruka/gocommon/uuids"
	"github.com/nyaruka/goflow/assets"
	"github.com/nyaruka/goflow/assets/static"
	"github.com/nyaruka/goflow/envs"
	"github.com/nyaruka/goflow/flows"
	"github.com/nyaruka/goflow/test"
	"github.com/nyaruka/goflow/utils"
	"github.com/nyaruka/mailroom/core/models"
	"github.com/nyaruka/mailroom/services/tickets/twilioflex"
	"github.com/nyaruka/mailroom/testsuite"
	"github.com/nyaruka/mailroom/testsuite/testdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOpenAndForward(t *testing.T) {
	ctx, rt, _, _ := testsuite.Get()

	defer dates.SetNowSource(dates.DefaultNowSource)
	dates.SetNowSource(dates.NewSequentialNowSource(time.Date(2019, 10, 7, 15, 21, 30, 0, time.UTC)))

	session, _, err := test.CreateTestSession("", envs.RedactionPolicyNone)
	require.NoError(t, err)

	defer uuids.SetGenerator(uuids.DefaultGenerator)
	defer httpx.SetRequestor(httpx.DefaultRequestor)

	uuids.SetGenerator(uuids.NewSeededGenerator(12345))

	conversationSid := "CH6442c09c93ba4d13966fa42e9b78f620"
	interactionSid := "KD11111111111111111111111111111111"
	interactionChannelSid := "UO22222222222222222222222222222222"
	forwardConversationSid := "CH180fa48ef2ba40a08fa5c9fb5c8ddd99"

	httpx.SetRequestor(httpx.NewMockRequestor(map[string][]httpx.MockResponse{
		fmt.Sprintf("https://conversations.twilio.com/v1/Services/%s/Conversations", serviceSid): {
			httpx.NewMockResponse(201, nil, `{
				"sid": "CH6442c09c93ba4d13966fa42e9b78f620",
				"account_sid": "AC81d44315e19372138bdaffcc13cf3b94",
				"chat_service_sid": "IS83760ec293f6814bc6f5de5612f21fc2",
				"friendly_name": "Cathy",
				"state": "active"
			}`),
		},
		fmt.Sprintf("https://conversations.twilio.com/v1/Services/%s/Conversations/%s/Participants", serviceSid, conversationSid): {
			httpx.NewMockResponse(201, nil, `{
				"sid": "MBf4015a97250d482889459f8e8819e09f",
				"conversation_sid": "CH6442c09c93ba4d13966fa42e9b78f620",
				"identity": "1234567"
			}`),
		},
		fmt.Sprintf("https://conversations.twilio.com/v1/Services/%s/Conversations/%s/Webhooks", serviceSid, conversationSid): {
			httpx.NewMockResponse(201, nil, `{
				"sid": "WHa8a9ae86063e494d9f3b754a8da85f8e",
				"conversation_sid": "CH6442c09c93ba4d13966fa42e9b78f620",
				"target": "webhook",
				"configuration": {
					"url": "https://mailroom.com/mr/tickets/types/twilioflex/event_callback/1234/4567",
					"method": "POST",
					"filters": ["onMessageAdded", "onConversationStateUpdated"]
				}
			}`),
		},
		fmt.Sprintf("https://conversations.twilio.com/v1/Services/%s/Conversations/%s/Messages", serviceSid, conversationSid): {
			httpx.NewMockResponse(201, nil, `{"sid":"IM1","body":"Hi! I'll try to help you!","author":"Bot"}`),
			httpx.NewMockResponse(201, nil, `{"sid":"IM2","body":"Where are you from?","author":"Bot"}`),
			httpx.NewMockResponse(201, nil, `{"sid":"IM3","body":"I'm from Brazil","author":"1234567"}`),
			httpx.MockConnectionError,
			httpx.NewMockResponse(201, nil, `{"sid":"IM4","body":"It's urgent","author":"10000"}`),
		},
		"https://flex-api.twilio.com/v1/Configuration": {
			httpx.NewMockResponse(200, nil, `{
				"account_sid": "AC81d44315e19273181bdaefac12cd3c12",
				"flex_instance_sid": "GO11111111111111111111111111111111"
			}`),
		},
		"https://flex-api.twilio.com/v1/Instances/GO11111111111111111111111111111111/InteractionWebhooks": {
			httpx.NewMockResponse(201, nil, `{
				"ttid": "flex_interactionwebhook_test123",
				"type": "interaction",
				"webhook_url": "https://mailroom.com/mr/tickets/types/twilioflex/event_callback/1234/4567",
				"webhook_events": ["onChannelStatusUpdated"]
			}`),
		},
		"https://flex-api.twilio.com/v1/Interactions": {
			httpx.NewMockResponse(201, nil, fmt.Sprintf(`{
				"sid": "%s",
				"channel": {"sid": "%s", "type": "chat"},
				"routing": {
					"properties": {
						"sid": "WT1d187abc335f7f16ff050a66f9b6a6b2",
						"attributes": {
							"flexInteractionChannelSid": "%s",
							"conversationSid": "%s",
							"flexInteractionSid": "%s"
						}
					}
				}
			}`, interactionSid, interactionChannelSid, interactionChannelSid, conversationSid, interactionSid)),
		},
		"https://link.to/dummy_image.jpg": {
			httpx.NewMockResponse(200, map[string]string{"Content-Type": "image/jpeg"}, `imagebytes`),
		},
		"https://link.to/dummy_video.mp4": {
			httpx.NewMockResponse(200, map[string]string{"Content-Type": "video/mp4"}, `videobytes`),
		},
		"https://link.to/dummy_audio.ogg": {
			httpx.NewMockResponse(200, map[string]string{"Content-Type": "audio/ogg"}, `audiobytes`),
		},
		fmt.Sprintf("https://mcs.us1.twilio.com/v1/Services/%s/Media", serviceSid): {
			httpx.NewMockResponse(201, nil, `{"sid":"ME59b872f1e52fbd6fe6ad956bbb4fa9bd","filename":"dummy_image.jpg","content_type":"image/jpeg"}`),
			httpx.NewMockResponse(201, nil, `{"sid":"ME60b872f1e52fbd6fe6ad956bbb4fa9ce","filename":"dummy_video.mp4","content_type":"video/mp4"}`),
			httpx.NewMockResponse(201, nil, `{"sid":"ME71b872f1e52fbd6fe6ad956bbb4fa9df","filename":"dummy_audio.ogg","content_type":"audio/ogg"}`),
		},
		fmt.Sprintf("https://conversations.twilio.com/v1/Services/%s/Conversations/%s/Messages", serviceSid, forwardConversationSid): {
			httpx.NewMockResponse(201, nil, `{"sid":"IMmedia1","author":"10000"}`),
			httpx.NewMockResponse(201, nil, `{"sid":"IMmedia2","author":"10000"}`),
			httpx.NewMockResponse(201, nil, `{"sid":"IMmedia3","author":"10000"}`),
			httpx.NewMockResponse(201, nil, `{"sid":"IMtext","body":"It's urgent","author":"10000"}`),
		},
	}))

	ticketer := flows.NewTicketer(static.NewTicketer(assets.TicketerUUID(uuids.New()), "Support", "twilioflex"))

	_, err = twilioflex.NewService(
		rt.Config,
		http.DefaultClient,
		nil,
		ticketer,
		map[string]string{},
	)
	assert.EqualError(t, err, "missing auth_token or account_sid or chat_service_sid or workspace_sid in twilio flex config")

	mockDB, mock, err := sqlmock.New()
	defer mockDB.Close()
	sqlxDB := sqlx.NewDb(mockDB, "sqlmock")

	dummyTime, _ := time.Parse(time.RFC1123, "2019-10-07T15:21:30")

	rows := sqlmock.NewRows([]string{"id", "uuid", "text", "high_priority", "created_on", "modified_on", "sent_on", "queued_on", "direction", "status", "visibility", "msg_type", "msg_count", "error_count", "next_attempt", "external_id", "attachments", "metadata", "broadcast_id", "channel_id", "contact_id", "contact_urn_id", "org_id", "topup_id"}).
		AddRow(100, "1348d654-e3dc-4f2f-add0-a9163dc48895", "Hi! I'll try to help you!", true, dummyTime, dummyTime, dummyTime, dummyTime, "O", "W", "V", "F", 1, 0, nil, "398", nil, nil, nil, 3, 2, 2, 3, 3).
		AddRow(101, "b9568e35-3a59-4f91-882f-fa021f591b13", "Where are you from?", true, dummyTime, dummyTime, dummyTime, dummyTime, "O", "W", "V", "F", 1, 0, nil, "399", nil, nil, nil, 3, 2, 2, 3, 3).
		AddRow(102, "c864c4e0-9863-4fd3-9f76-bee481b4a138", "I'm from Brazil", false, dummyTime, dummyTime, dummyTime, dummyTime, "I", "P", "V", "F", 1, 0, nil, "400", nil, nil, nil, 3, 2, 2, 3, nil)

	after, err := time.Parse("2006-01-02T15:04:05", "2019-10-07T15:21:30")
	assert.NoError(t, err)

	mock.ExpectQuery("SELECT").
		WithArgs(1234567, after).
		WillReturnRows(rows)

	twilioflex.SetDB(sqlxDB)

	svcMissingWorkflow, err := twilioflex.NewService(
		rt.Config,
		http.DefaultClient,
		nil,
		ticketer,
		map[string]string{
			"auth_token":       authToken,
			"account_sid":      accountSid,
			"chat_service_sid": serviceSid,
			"workspace_sid":    workspaceSid,
			"flex_flow_sid":    flexFlowSid,
		},
	)
	assert.NoError(t, err)

	logger := &flows.HTTPLogger{}
	oa, err := models.GetOrgAssets(ctx, rt, testdata.Org1.ID)
	require.NoError(t, err)
	defaultTopic := oa.SessionAssets().Topics().FindByName("General")

	_, err = svcMissingWorkflow.Open(session, defaultTopic, "Where are my cookies?", nil, logger.Log)
	assert.EqualError(t, err, "missing workflow_sid in twilio flex config")

	svc, err := twilioflex.NewService(
		rt.Config,
		http.DefaultClient,
		nil,
		ticketer,
		map[string]string{
			"auth_token":       authToken,
			"account_sid":      accountSid,
			"chat_service_sid": serviceSid,
			"workspace_sid":    workspaceSid,
			"workflow_sid":     workflowSid,
			"flex_flow_sid":    flexFlowSid,
		},
	)
	assert.NoError(t, err)

	logger = &flows.HTTPLogger{}
	ticket, err := svc.Open(session, defaultTopic, "Where are my cookies?", nil, logger.Log)

	assert.NoError(t, err)
	assert.Equal(t, flows.TicketUUID("e7187099-7d38-4f60-955c-325957214c42"), ticket.UUID())
	assert.Equal(t, "General", ticket.Topic().Name())
	assert.Equal(t, "Where are my cookies?", ticket.Body())
	assert.Equal(t, twilioflex.FormatExternalID(conversationSid, interactionSid, interactionChannelSid), ticket.ExternalID())
	// conversation + participant + conversation webhook + 3 history msgs + config + interaction webhook + interaction
	assert.Equal(t, 9, len(logger.Logs))

	dbTicket := models.NewTicket(ticket.UUID(), testdata.Org1.ID, testdata.Cathy.ID, testdata.Twilioflex.ID, ticket.ExternalID(), testdata.DefaultTopic.ID, "Where are my cookies?", models.NilUserID, map[string]interface{}{
		"contact-uuid":    string(testdata.Cathy.UUID),
		"contact-display": "Cathy",
	})
	logger = &flows.HTTPLogger{}
	err = svc.Forward(dbTicket, flows.MsgUUID("4fa340ae-1fb0-4666-98db-2177fe9bf31c"), "It's urgent", nil, logger.Log)
	assert.EqualError(t, err, "error calling Twilio: unable to connect to server")

	logger = &flows.HTTPLogger{}
	err = svc.Forward(dbTicket, flows.MsgUUID("4fa340ae-1fb0-4666-98db-2177fe9bf31c"), "It's urgent", nil, logger.Log)
	assert.NoError(t, err)
	assert.Equal(t, 1, len(logger.Logs))

	dbTicket2 := models.NewTicket("645eee60-7e84-4a9e-ade3-4fce01ae28f1", testdata.Org1.ID, testdata.Cathy.ID, testdata.Twilioflex.ID, twilioflex.FormatExternalID(forwardConversationSid, interactionSid, interactionChannelSid), testdata.DefaultTopic.ID, "Where are my cookies?", models.NilUserID, map[string]interface{}{
		"contact-uuid":    string(testdata.Cathy.UUID),
		"contact-display": "Cathy",
	})

	logger = &flows.HTTPLogger{}
	attachments := []utils.Attachment{
		"image/jpg:https://link.to/dummy_image.jpg",
		"video/mp4:https://link.to/dummy_video.mp4",
		"audio/ogg:https://link.to/dummy_audio.ogg",
	}
	err = svc.Forward(dbTicket2, flows.MsgUUID("5ga340ae-1fb0-4666-98db-2177fe9bf31c"), "It's urgent", attachments, logger.Log)
	assert.NoError(t, err)
	assert.Equal(t, 7, len(logger.Logs))
}

func TestCloseAndReopen(t *testing.T) {
	_, rt, _, _ := testsuite.Get()

	defer uuids.SetGenerator(uuids.DefaultGenerator)
	defer httpx.SetRequestor(httpx.DefaultRequestor)

	uuids.SetGenerator(uuids.NewSeededGenerator(12345))

	interactionSid := "KD11111111111111111111111111111111"
	channelSid1 := "UO22222222222222222222222222222222"
	channelSid2 := "UO33333333333333333333333333333333"

	httpx.SetRequestor(httpx.NewMockRequestor(map[string][]httpx.MockResponse{
		fmt.Sprintf("https://flex-api.twilio.com/v1/Interactions/%s/Channels/%s", interactionSid, channelSid1): {
			httpx.MockConnectionError,
			httpx.NewMockResponse(200, nil, `{"sid":"UO22222222222222222222222222222222","status":"closed"}`),
		},
		fmt.Sprintf("https://flex-api.twilio.com/v1/Interactions/%s/Channels/%s", interactionSid, channelSid2): {
			httpx.NewMockResponse(200, nil, `{"sid":"UO33333333333333333333333333333333","status":"closed"}`),
		},
	}))

	ticketer := flows.NewTicketer(static.NewTicketer(assets.TicketerUUID(uuids.New()), "Support", "twilioflex"))

	svc, err := twilioflex.NewService(
		rt.Config,
		http.DefaultClient,
		nil,
		ticketer,
		map[string]string{
			"auth_token":       authToken,
			"account_sid":      accountSid,
			"chat_service_sid": serviceSid,
			"workspace_sid":    workspaceSid,
			"workflow_sid":     workflowSid,
			"flex_flow_sid":    flexFlowSid,
		},
	)
	assert.NoError(t, err)

	ticket1 := models.NewTicket("88bfa1dc-be33-45c2-b469-294ecb0eba90", testdata.Org1.ID, testdata.Cathy.ID, testdata.Twilioflex.ID, twilioflex.FormatExternalID("CH6442c09c93ba4d13966fa42e9b78f620", interactionSid, channelSid1), testdata.DefaultTopic.ID, "Where my cookies?", models.NilUserID, nil)
	ticket2 := models.NewTicket("645eee60-7e84-4a9e-ade3-4fce01ae28f1", testdata.Org1.ID, testdata.Bob.ID, testdata.Twilioflex.ID, twilioflex.FormatExternalID("CH8692e17c93ba4d13966fa42e9b78f853", interactionSid, channelSid2), testdata.DefaultTopic.ID, "Where my shoes?", models.NilUserID, nil)

	logger := &flows.HTTPLogger{}
	err = svc.Close([]*models.Ticket{ticket1, ticket2}, logger.Log)
	assert.EqualError(t, err, "error calling Twilio API: unable to connect to server")

	logger = &flows.HTTPLogger{}
	err = svc.Close([]*models.Ticket{ticket1, ticket2}, logger.Log)
	assert.NoError(t, err)

	err = svc.Reopen([]*models.Ticket{ticket2}, logger.Log)
	assert.EqualError(t, err, "Twilio Flex ticket type doesn't support reopening")
}
