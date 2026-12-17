package twilioflex_test

import (
	"fmt"
	"net/http"
	"testing"

	"github.com/nyaruka/gocommon/httpx"
	"github.com/nyaruka/mailroom/services/tickets/twilioflex"
	"github.com/stretchr/testify/assert"
)

const (
	authToken    = "token"
	accountSid   = "AC81d44315e19273181bdaefac12cd3c12"
	serviceSid   = "IS83760ec293f6814bc6f5de5612f21fc2"
	workspaceSid = "WS645912e5aefc6727d71fe638c0173119"
	workflowSid  = "WW645912e5aefc6727d71fe638c0173119"
	flexFlowSid  = "FObbde8f8e54f04afaef924046f728a44d"
)

func TestCreateConversation(t *testing.T) {
	defer httpx.SetRequestor(httpx.DefaultRequestor)
	httpx.SetRequestor(httpx.NewMockRequestor(map[string][]httpx.MockResponse{
		fmt.Sprintf("https://conversations.twilio.com/v1/Services/%s/Conversations", serviceSid): {
			httpx.MockConnectionError,
			httpx.NewMockResponse(400, nil, `{"message": "Something went wrong", "code": 1234}`),
			httpx.NewMockResponse(201, nil, `{
				"sid": "CH6442c09c93ba4d13966fa42e9b78f620",
				"account_sid": "AC81d44315e19273181bdaefac12cd3c12",
				"chat_service_sid": "IS83760ec293f6814bc6f5de5612f21fc2",
				"friendly_name": "dummy user",
				"state": "active",
				"url": "https://conversations.twilio.com/v1/Services/IS83760ec293f6814bc6f5de5612f21fc2/Conversations/CH6442c09c93ba4d13966fa42e9b78f620"
			}`),
		},
	}))

	client := twilioflex.NewClient(http.DefaultClient, nil, authToken, accountSid, serviceSid, workspaceSid, workflowSid, flexFlowSid)
	params := &twilioflex.CreateConversationParams{FriendlyName: "dummy user"}

	_, _, err := client.CreateConversation(params)
	assert.EqualError(t, err, "unable to connect to server")

	_, _, err = client.CreateConversation(params)
	assert.EqualError(t, err, "Something went wrong")

	conversation, _, err := client.CreateConversation(params)
	assert.NoError(t, err)
	assert.Equal(t, "CH6442c09c93ba4d13966fa42e9b78f620", conversation.Sid)
}

func TestCreateParticipant(t *testing.T) {
	conversationSid := "CH6442c09c93ba4d13966fa42e9b78f620"
	defer httpx.SetRequestor(httpx.DefaultRequestor)
	httpx.SetRequestor(httpx.NewMockRequestor(map[string][]httpx.MockResponse{
		fmt.Sprintf("https://conversations.twilio.com/v1/Services/%s/Conversations/%s/Participants", serviceSid, conversationSid): {
			httpx.MockConnectionError,
			httpx.NewMockResponse(400, nil, `{"message": "Something went wrong", "code": 1234}`),
			httpx.NewMockResponse(201, nil, `{
				"sid": "MBf4015a97250d482889459f8e8819e09f",
				"account_sid": "AC81d44315e19273181bdaefac12cd3c12",
				"conversation_sid": "CH6442c09c93ba4d13966fa42e9b78f620",
				"identity": "123"
			}`),
		},
	}))

	client := twilioflex.NewClient(http.DefaultClient, nil, authToken, accountSid, serviceSid, workspaceSid, workflowSid, flexFlowSid)
	params := &twilioflex.CreateParticipantParams{Identity: "123"}

	_, _, err := client.CreateParticipant(conversationSid, params)
	assert.EqualError(t, err, "unable to connect to server")

	_, _, err = client.CreateParticipant(conversationSid, params)
	assert.EqualError(t, err, "Something went wrong")

	participant, _, err := client.CreateParticipant(conversationSid, params)
	assert.NoError(t, err)
	assert.Equal(t, "123", participant.Identity)
}

func TestCreateConversationWebhook(t *testing.T) {
	conversationSid := "CH6442c09c93ba4d13966fa42e9b78f620"
	defer httpx.SetRequestor(httpx.DefaultRequestor)
	httpx.SetRequestor(httpx.NewMockRequestor(map[string][]httpx.MockResponse{
		fmt.Sprintf("https://conversations.twilio.com/v1/Services/%s/Conversations/%s/Webhooks", serviceSid, conversationSid): {
			httpx.MockConnectionError,
			httpx.NewMockResponse(400, nil, `{"message": "Something went wrong", "code": 1234}`),
			httpx.NewMockResponse(201, nil, `{
				"sid": "WHa8a9ae86063e494d9f3b754a8da85f8e",
				"account_sid": "AC81d44315e19273181bdaefac12cd3c12",
				"conversation_sid": "CH6442c09c93ba4d13966fa42e9b78f620",
				"target": "webhook",
				"configuration": {
					"url": "https://mailroom.com/mr/tickets/types/twilioflex/event_callback/1234/4567",
					"method": "POST",
					"filters": ["onMessageAdded", "onConversationStateUpdated"]
				}
			}`),
		},
	}))

	client := twilioflex.NewClient(http.DefaultClient, nil, authToken, accountSid, serviceSid, workspaceSid, workflowSid, flexFlowSid)
	params := &twilioflex.CreateConversationWebhookParams{
		Target:               "webhook",
		ConfigurationUrl:     "https://mailroom.com/mr/tickets/types/twilioflex/event_callback/1234/4567",
		ConfigurationMethod:  "POST",
		ConfigurationFilters: []string{"onMessageAdded", "onConversationStateUpdated"},
	}

	_, _, err := client.CreateConversationWebhook(conversationSid, params)
	assert.EqualError(t, err, "unable to connect to server")

	_, _, err = client.CreateConversationWebhook(conversationSid, params)
	assert.EqualError(t, err, "Something went wrong")

	webhook, _, err := client.CreateConversationWebhook(conversationSid, params)
	assert.NoError(t, err)
	assert.Equal(t, "CH6442c09c93ba4d13966fa42e9b78f620", webhook.ConversationSid)
}

func TestFetchConfiguration(t *testing.T) {
	defer httpx.SetRequestor(httpx.DefaultRequestor)
	httpx.SetRequestor(httpx.NewMockRequestor(map[string][]httpx.MockResponse{
		"https://flex-api.twilio.com/v1/Configuration": {
			httpx.MockConnectionError,
			httpx.NewMockResponse(200, nil, `{"account_sid":"AC81d44315e19273181bdaefac12cd3c12","flex_instance_sid":"GO11111111111111111111111111111111"}`),
		},
	}))

	client := twilioflex.NewClient(http.DefaultClient, nil, authToken, accountSid, serviceSid, workspaceSid, workflowSid, flexFlowSid)
	_, _, err := client.FetchConfiguration()
	assert.EqualError(t, err, "unable to connect to server")

	config, _, err := client.FetchConfiguration()
	assert.NoError(t, err)
	assert.Equal(t, "GO11111111111111111111111111111111", config.FlexInstanceSid)
}

func TestCreateInteractionWebhook(t *testing.T) {
	instanceSid := "GO11111111111111111111111111111111"
	defer httpx.SetRequestor(httpx.DefaultRequestor)
	httpx.SetRequestor(httpx.NewMockRequestor(map[string][]httpx.MockResponse{
		fmt.Sprintf("https://flex-api.twilio.com/v1/Instances/%s/InteractionWebhooks", instanceSid): {
			httpx.MockConnectionError,
			httpx.NewMockResponse(201, nil, `{"ttid":"flex_interactionwebhook_test123","type":"interaction"}`),
		},
	}))

	client := twilioflex.NewClient(http.DefaultClient, nil, authToken, accountSid, serviceSid, workspaceSid, workflowSid, flexFlowSid)
	params := &twilioflex.CreateInteractionWebhookParams{
		Type:          "interaction",
		WebhookUrl:    "https://example.com/callback",
		WebhookMethod: "POST",
		WebhookEvents: []string{"onChannelStatusUpdated"},
		FriendlyName:  "test",
	}

	_, _, err := client.CreateInteractionWebhook(instanceSid, params)
	assert.EqualError(t, err, "unable to connect to server")

	webhook, _, err := client.CreateInteractionWebhook(instanceSid, params)
	assert.NoError(t, err)
	assert.Equal(t, "flex_interactionwebhook_test123", webhook.Ttid)
}

func TestCreateInteraction(t *testing.T) {
	defer httpx.SetRequestor(httpx.DefaultRequestor)
	httpx.SetRequestor(httpx.NewMockRequestor(map[string][]httpx.MockResponse{
		"https://flex-api.twilio.com/v1/Interactions": {
			httpx.MockConnectionError,
			httpx.NewMockResponse(400, nil, `{"message": "Something went wrong", "code": 1234}`),
			httpx.NewMockResponse(201, nil, `{
				"sid": "KD11111111111111111111111111111111",
				"channel": {
					"type": "chat"
				},
				"routing": {
					"properties": {
						"sid": "WT1d187abc335f7f16ff050a66f9b6a6b2",
						"attributes": {
							"flexInteractionChannelSid": "UO22222222222222222222222222222222",
							"conversationSid": "CH6442c09c93ba4d13966fa42e9b78f620",
							"flexInteractionSid": "KD11111111111111111111111111111111"
						}
					}
				},
				"url": "https://flex-api.twilio.com/v1/Interactions/KD11111111111111111111111111111111"
			}`),
			httpx.NewMockResponse(201, nil, `{
				"sid": "KD33333333333333333333333333333333",
				"channel": {"type": "chat"},
				"routing": {
					"properties": {
						"attributes": "{\"flexInteractionChannelSid\":\"UO44444444444444444444444444444444\"}"
					}
				}
			}`),
		},
	}))

	client := twilioflex.NewClient(http.DefaultClient, nil, authToken, accountSid, serviceSid, workspaceSid, workflowSid, flexFlowSid)
	params := &twilioflex.CreateInteractionParams{
		Channel: twilioflex.InteractionChannelParams{
			Type:        "chat",
			InitiatedBy: "customer",
			Properties: map[string]interface{}{
				"media_channel_sid": "CH6442c09c93ba4d13966fa42e9b78f620",
			},
		},
		Routing: twilioflex.InteractionRoutingParams{
			Properties: twilioflex.InteractionRoutingProperties{
				WorkspaceSid:          workspaceSid,
				WorkflowSid:           workflowSid,
				TaskChannelUniqueName: "chat",
				Attributes:            map[string]interface{}{"from": "123"},
			},
		},
	}

	_, _, err := client.CreateInteraction(params)
	assert.EqualError(t, err, "unable to connect to server")

	_, _, err = client.CreateInteraction(params)
	assert.EqualError(t, err, "Something went wrong")

	interaction, _, err := client.CreateInteraction(params)
	assert.NoError(t, err)
	assert.Equal(t, "KD11111111111111111111111111111111", interaction.Sid)
	assert.Equal(t, "UO22222222222222222222222222222222", twilioflex.InteractionChannelSidFromResponse(interaction))

	interaction, _, err = client.CreateInteraction(params)
	assert.NoError(t, err)
	assert.Equal(t, "UO44444444444444444444444444444444", twilioflex.InteractionChannelSidFromResponse(interaction))
}

func TestCreateMessage(t *testing.T) {
	conversationSid := "CH6442c09c93ba4d13966fa42e9b78f620"
	defer httpx.SetRequestor(httpx.DefaultRequestor)
	httpx.SetRequestor(httpx.NewMockRequestor(map[string][]httpx.MockResponse{
		fmt.Sprintf("https://conversations.twilio.com/v1/Services/%s/Conversations/%s/Messages", serviceSid, conversationSid): {
			httpx.MockConnectionError,
			httpx.NewMockResponse(400, nil, `{"message": "Something went wrong", "code": 1234}`),
			httpx.NewMockResponse(201, nil, `{
				"sid": "IM8842e723153b459b9e03a0bae87298d8",
				"account_sid": "AC81d44315e19273181bdaefac12cd3c12",
				"conversation_sid": "CH6442c09c93ba4d13966fa42e9b78f620",
				"author": "123",
				"body": "hello",
				"index": 0
			}`),
		},
	}))

	client := twilioflex.NewClient(http.DefaultClient, nil, authToken, accountSid, serviceSid, workspaceSid, workflowSid, flexFlowSid)
	msg := &twilioflex.CreateConversationMessageParams{Author: "123", Body: "hello"}

	_, _, err := client.CreateMessage(conversationSid, msg)
	assert.EqualError(t, err, "unable to connect to server")

	_, _, err = client.CreateMessage(conversationSid, msg)
	assert.EqualError(t, err, "Something went wrong")

	response, _, err := client.CreateMessage(conversationSid, msg)
	assert.NoError(t, err)
	assert.Equal(t, "hello", response.Body)
}

func TestCloseInteractionChannel(t *testing.T) {
	interactionSid := "KD11111111111111111111111111111111"
	channelSid := "UO22222222222222222222222222222222"
	defer httpx.SetRequestor(httpx.DefaultRequestor)
	httpx.SetRequestor(httpx.NewMockRequestor(map[string][]httpx.MockResponse{
		fmt.Sprintf("https://flex-api.twilio.com/v1/Interactions/%s/Channels/%s", interactionSid, channelSid): {
			httpx.MockConnectionError,
			httpx.NewMockResponse(400, nil, `{"message": "Something went wrong", "code": 1234}`),
			httpx.NewMockResponse(200, nil, `{
				"sid": "UO22222222222222222222222222222222",
				"interaction_sid": "KD11111111111111111111111111111111",
				"type": "chat",
				"status": "closed"
			}`),
		},
	}))

	client := twilioflex.NewClient(http.DefaultClient, nil, authToken, accountSid, serviceSid, workspaceSid, workflowSid, flexFlowSid)

	_, _, err := client.CloseInteractionChannel(interactionSid, channelSid)
	assert.EqualError(t, err, "unable to connect to server")

	_, _, err = client.CloseInteractionChannel(interactionSid, channelSid)
	assert.EqualError(t, err, "Something went wrong")

	response, _, err := client.CloseInteractionChannel(interactionSid, channelSid)
	assert.NoError(t, err)
	assert.Equal(t, "closed", response.Status)
}

func TestCreateMediaResource(t *testing.T) {
	defer httpx.SetRequestor(httpx.DefaultRequestor)
	httpx.SetRequestor(httpx.NewMockRequestor(map[string][]httpx.MockResponse{
		fmt.Sprintf("https://mcs.us1.twilio.com/v1/Services/%s/Media", serviceSid): {
			httpx.MockConnectionError,
			httpx.NewMockResponse(400, nil, `{"message": "Something went wrong", "code": 1234}`),
			httpx.NewMockResponse(201, nil, `{
				"sid": "ME59b872f1e52fbd6fe6ad956bbb4fa9bd",
				"service_sid": "IS83760ec293f6814bc6f5de5612f21fc2",
				"filename": "00ac28a5d76a30d5c8ec4f3a73964887.jpg",
				"content_type": "image/jpeg",
				"links": {"content": "/v1/Services/IS83760ec293f6814bc6f5de5612f21fc2/Media/ME59b872f1e52fbd6fe6ad956bbb4fa9bd/Content"}
			}`),
		},
	}))

	client := twilioflex.NewClient(http.DefaultClient, nil, authToken, accountSid, serviceSid, workspaceSid, workflowSid, flexFlowSid)
	mediaContent := &twilioflex.CreateMediaParams{FileName: "00ac28a5d76a30d5c8ec4f3a73964887.jpg", Media: []byte("")}

	_, _, err := client.CreateMedia(mediaContent)
	assert.EqualError(t, err, "unable to connect to server")

	_, _, err = client.CreateMedia(mediaContent)
	assert.EqualError(t, err, "Something went wrong")

	response, _, err := client.CreateMedia(mediaContent)
	assert.NoError(t, err)
	assert.Equal(t, "00ac28a5d76a30d5c8ec4f3a73964887.jpg", response.Filename)
}

func TestFetchMedia(t *testing.T) {
	mediaSid := "ME59b872f1e52fbd6fe6ad956bbb4fa9bd"
	defer httpx.SetRequestor(httpx.DefaultRequestor)
	httpx.SetRequestor(httpx.NewMockRequestor(map[string][]httpx.MockResponse{
		fmt.Sprintf("https://mcs.us1.twilio.com/v1/Services/%s/Media/%s", serviceSid, mediaSid): {
			httpx.MockConnectionError,
			httpx.NewMockResponse(400, nil, `{"message": "Something went wrong", "code": 1234}`),
			httpx.NewMockResponse(200, nil, `{
				"sid": "ME59b872f1e52fbd6fe6ad956bbb4fa9bd",
				"service_sid": "IS83760ec293f6814bc6f5de5612f21fc2",
				"filename": "00ac28a5d76a30d5c8ec4f3a73964887.jpg",
				"content_type": "image/jpeg",
				"links": {
					"content": "/v1/Services/IS83760ec293f6814bc6f5de5612f21fc2/Media/ME59b872f1e52fbd6fe6ad956bbb4fa9bd/Content",
					"content_direct_temporary": "https://media.us1.twilio.com/ME59b872f1e52fbd6fe6ad956bbb4fa9bd"
				}
			}`),
		},
	}))

	client := twilioflex.NewClient(http.DefaultClient, nil, authToken, accountSid, serviceSid, workspaceSid, workflowSid, flexFlowSid)

	_, _, err := client.FetchMedia(mediaSid)
	assert.EqualError(t, err, "unable to connect to server")

	_, _, err = client.FetchMedia(mediaSid)
	assert.EqualError(t, err, "Something went wrong")

	response, _, err := client.FetchMedia(mediaSid)
	assert.NoError(t, err)
	assert.Equal(t, "ME59b872f1e52fbd6fe6ad956bbb4fa9bd", response.Sid)
}

func TestFetchMessage(t *testing.T) {
	messageSid := "IM40d3a2b3404b4a10a1c914e8d780b3cc"
	conversationSid := "CHc73a3d9cf9f44afc8500ab01ce8ee0b9"
	defer httpx.SetRequestor(httpx.DefaultRequestor)
	httpx.SetRequestor(httpx.NewMockRequestor(map[string][]httpx.MockResponse{
		fmt.Sprintf("https://conversations.twilio.com/v1/Services/%s/Conversations/%s/Messages/%s", serviceSid, conversationSid, messageSid): {
			httpx.MockConnectionError,
			httpx.NewMockResponse(400, nil, `{"message": "Something went wrong", "code": 1234}`),
			httpx.NewMockResponse(200, nil, `{
				"sid": "IM40d3a2b3404b4a10a1c914e8d780b3cc",
				"conversation_sid": "CHc73a3d9cf9f44afc8500ab01ce8ee0b9",
				"author": "system",
				"body": "Hello",
				"index": 0
			}`),
		},
	}))

	client := twilioflex.NewClient(http.DefaultClient, nil, authToken, accountSid, serviceSid, workspaceSid, workflowSid, flexFlowSid)

	_, _, err := client.FetchMessage(conversationSid, messageSid)
	assert.EqualError(t, err, "unable to connect to server")

	_, _, err = client.FetchMessage(conversationSid, messageSid)
	assert.EqualError(t, err, "Something went wrong")

	response, _, err := client.FetchMessage(conversationSid, messageSid)
	assert.NoError(t, err)
	assert.Equal(t, "Hello", response.Body)
}

func TestParseAndFormatExternalID(t *testing.T) {
	formatted := twilioflex.FormatExternalID("CHaaa", "KDbbb", "UOccc")
	assert.Equal(t, "CHaaa:KDbbb:UOccc", formatted)

	conversation, interaction, channel := twilioflex.ParseExternalID(formatted)
	assert.Equal(t, "CHaaa", conversation)
	assert.Equal(t, "KDbbb", interaction)
	assert.Equal(t, "UOccc", channel)

	conversation, interaction, channel = twilioflex.ParseExternalID("CHlegacyonly")
	assert.Equal(t, "CHlegacyonly", conversation)
	assert.Equal(t, "", interaction)
	assert.Equal(t, "", channel)
}
