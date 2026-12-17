package twilioflex

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/google/go-querystring/query"
	"github.com/nyaruka/gocommon/httpx"
	"github.com/nyaruka/gocommon/jsonx"
)

type baseClient struct {
	httpClient   *http.Client
	httpRetries  *httpx.RetryConfig
	authToken    string
	accountSid   string
	serviceSid   string
	workspaceSid string
	workflowSid  string
	flexFlowSid  string
}

func newBaseClient(httpClient *http.Client, httpRetries *httpx.RetryConfig, authToken, accountSid, serviceSid, workspaceSid, workflowSid, flexFlowSid string) baseClient {
	return baseClient{
		httpClient:   httpClient,
		httpRetries:  httpRetries,
		authToken:    authToken,
		accountSid:   accountSid,
		serviceSid:   serviceSid,
		workspaceSid: workspaceSid,
		workflowSid:  workflowSid,
		flexFlowSid:  flexFlowSid,
	}
}

type errorResponse struct {
	Code     int32  `json:"code,omitempty"`
	Message  string `json:"message,omitempty"`
	MoreInfo string `json:"more_info,omitempty"`
	Status   int32  `json:"status,omitempty"`
}

func (c *baseClient) request(method, requestURL string, payload url.Values, response interface{}) (*httpx.Trace, error) {
	data := strings.NewReader(payload.Encode())
	req, err := httpx.NewRequest(method, requestURL, data, map[string]string{})
	if err != nil {
		return nil, err
	}
	req.SetBasicAuth(c.accountSid, c.authToken)
	req.Header.Add("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Add("Content-Length", strconv.Itoa(len(payload.Encode())))

	trace, err := httpx.DoTrace(c.httpClient, req, c.httpRetries, nil, -1)
	if err != nil {
		return trace, err
	}

	if trace.Response.StatusCode >= 400 {
		response := &errorResponse{}
		jsonx.Unmarshal(trace.ResponseBody, response)
		return trace, errors.New(response.Message)
	}

	if response != nil {
		return trace, jsonx.Unmarshal(trace.ResponseBody, response)
	}
	return trace, nil
}

func (c *baseClient) post(requestURL string, payload url.Values, response interface{}) (*httpx.Trace, error) {
	return c.request("POST", requestURL, payload, response)
}

func (c *baseClient) get(requestURL string, payload url.Values, response interface{}) (*httpx.Trace, error) {
	return c.request("GET", requestURL, payload, response)
}

type Client struct {
	baseClient
}

// NewClient returns a new Twilio Flex Conversations / Interactions client.
func NewClient(httpClient *http.Client, httpRetries *httpx.RetryConfig, authToken, accountSid, serviceSid, workspaceSid, workflowSid, flexFlowSid string) *Client {
	return &Client{
		baseClient: newBaseClient(httpClient, httpRetries, authToken, accountSid, serviceSid, workspaceSid, workflowSid, flexFlowSid),
	}
}

func (c *Client) conversationsBase() string {
	return fmt.Sprintf("https://conversations.twilio.com/v1/Services/%s", c.serviceSid)
}

// CreateConversation creates a Twilio Conversation.
func (c *Client) CreateConversation(params *CreateConversationParams) (*Conversation, *httpx.Trace, error) {
	requestURL := c.conversationsBase() + "/Conversations"
	response := &Conversation{}
	data, err := query.Values(params)
	if err != nil {
		return nil, nil, err
	}
	data = removeEmpties(data)
	trace, err := c.post(requestURL, data, response)
	if err != nil {
		return nil, trace, err
	}
	return response, trace, nil
}

// CreateParticipant adds a chat participant to a conversation.
func (c *Client) CreateParticipant(conversationSid string, params *CreateParticipantParams) (*Participant, *httpx.Trace, error) {
	requestURL := fmt.Sprintf("%s/Conversations/%s/Participants", c.conversationsBase(), conversationSid)
	response := &Participant{}
	data, err := query.Values(params)
	if err != nil {
		return nil, nil, err
	}
	data = removeEmpties(data)
	trace, err := c.post(requestURL, data, response)
	if err != nil {
		return nil, trace, err
	}
	return response, trace, nil
}

// CreateConversationWebhook creates a conversation-scoped webhook.
func (c *Client) CreateConversationWebhook(conversationSid string, params *CreateConversationWebhookParams) (*ConversationWebhook, *httpx.Trace, error) {
	requestURL := fmt.Sprintf("%s/Conversations/%s/Webhooks", c.conversationsBase(), conversationSid)
	response := &ConversationWebhook{}
	data := url.Values{
		"Target":                []string{params.Target},
		"Configuration.Url":     []string{params.ConfigurationUrl},
		"Configuration.Method":  []string{params.ConfigurationMethod},
		"Configuration.Filters": params.ConfigurationFilters,
	}
	trace, err := c.post(requestURL, data, response)
	if err != nil {
		return nil, trace, err
	}
	return response, trace, nil
}

// FetchConfiguration fetches Flex Configuration (includes flex_instance_sid).
func (c *Client) FetchConfiguration() (*FlexConfiguration, *httpx.Trace, error) {
	response := &FlexConfiguration{}
	trace, err := c.get("https://flex-api.twilio.com/v1/Configuration", url.Values{}, response)
	if err != nil {
		return nil, trace, err
	}
	return response, trace, nil
}

// CreateInteractionWebhook registers an Interaction webhook (per-interaction or global).
func (c *Client) CreateInteractionWebhook(instanceSid string, params *CreateInteractionWebhookParams) (*InteractionWebhook, *httpx.Trace, error) {
	requestURL := fmt.Sprintf("https://flex-api.twilio.com/v1/Instances/%s/InteractionWebhooks", instanceSid)
	response := &InteractionWebhook{}
	data := url.Values{
		"Type":          []string{params.Type},
		"WebhookUrl":    []string{params.WebhookUrl},
		"WebhookMethod": []string{params.WebhookMethod},
		"FriendlyName":  []string{params.FriendlyName},
	}
	for _, event := range params.WebhookEvents {
		data.Add("WebhookEvents", event)
	}
	data = removeEmpties(data)
	trace, err := c.post(requestURL, data, response)
	if err != nil {
		return nil, trace, err
	}
	return response, trace, nil
}

// CreateInteraction creates a Flex Interaction bound to a conversation.
func (c *Client) CreateInteraction(params *CreateInteractionParams) (*Interaction, *httpx.Trace, error) {
	requestURL := "https://flex-api.twilio.com/v1/Interactions"
	response := &Interaction{}

	channelJSON, err := json.Marshal(params.Channel)
	if err != nil {
		return nil, nil, err
	}
	routingJSON, err := json.Marshal(params.Routing)
	if err != nil {
		return nil, nil, err
	}

	data := url.Values{
		"Channel": []string{string(channelJSON)},
		"Routing": []string{string(routingJSON)},
	}
	for _, ttid := range params.WebhookTtids {
		if ttid != "" {
			data.Add("WebhookTtid", ttid)
		}
	}
	trace, err := c.post(requestURL, data, response)
	if err != nil {
		return nil, trace, err
	}
	return response, trace, nil
}

// CreateMessage creates a message in a conversation.
func (c *Client) CreateMessage(conversationSid string, message *CreateConversationMessageParams) (*ConversationMessage, *httpx.Trace, error) {
	requestURL := fmt.Sprintf("%s/Conversations/%s/Messages", c.conversationsBase(), conversationSid)
	response := &ConversationMessage{}
	data, err := query.Values(message)
	if err != nil {
		return nil, nil, err
	}
	data = removeEmpties(data)
	trace, err := c.post(requestURL, data, response)
	if err != nil {
		return nil, trace, err
	}
	return response, trace, nil
}

// FetchMessage fetches a conversation message by SID.
func (c *Client) FetchMessage(conversationSid, messageSid string) (*ConversationMessage, *httpx.Trace, error) {
	requestURL := fmt.Sprintf("%s/Conversations/%s/Messages/%s", c.conversationsBase(), conversationSid, messageSid)
	response := &ConversationMessage{}
	trace, err := c.get(requestURL, url.Values{}, response)
	if err != nil {
		return nil, trace, err
	}
	return response, trace, nil
}

// CloseInteractionChannel closes an interaction channel and completes associated tasks.
func (c *Client) CloseInteractionChannel(interactionSid, channelSid string) (*InteractionChannel, *httpx.Trace, error) {
	requestURL := fmt.Sprintf("https://flex-api.twilio.com/v1/Interactions/%s/Channels/%s", interactionSid, channelSid)
	response := &InteractionChannel{}
	routingJSON, err := json.Marshal(map[string]string{"status": "closed"})
	if err != nil {
		return nil, nil, err
	}
	data := url.Values{
		"Status":  []string{"closed"},
		"Routing": []string{string(routingJSON)},
	}
	trace, err := c.post(requestURL, data, response)
	if err != nil {
		return nil, trace, err
	}
	return response, trace, nil
}

func (c *Client) CreateMedia(media *CreateMediaParams) (*Media, *httpx.Trace, error) {
	requestURL := fmt.Sprintf("https://mcs.us1.twilio.com/v1/Services/%s/Media", c.serviceSid)
	response := &Media{}

	body := &bytes.Buffer{}
	writer := multipart.NewWriter(body)
	mediaPart, err := writer.CreateFormFile("Media", media.FileName)
	if err != nil {
		return nil, nil, err
	}
	mediaReader := bytes.NewReader(media.Media)
	io.Copy(mediaPart, mediaReader)

	filenamePart, err := writer.CreateFormField("FileName")
	if err != nil {
		return nil, nil, err
	}
	filenameReader := bytes.NewReader([]byte(media.FileName))
	io.Copy(filenamePart, filenameReader)

	writer.Close()

	req, err := httpx.NewRequest("POST", requestURL, body, map[string]string{})
	if err != nil {
		return nil, nil, err
	}
	req.SetBasicAuth(c.accountSid, c.authToken)
	req.Header.Add("Content-Type", writer.FormDataContentType())

	trace, err := httpx.DoTrace(c.httpClient, req, c.httpRetries, nil, -1)
	if err != nil {
		return nil, trace, err
	}

	if trace.Response.StatusCode >= 400 {
		response := &errorResponse{}
		jsonx.Unmarshal(trace.ResponseBody, response)
		return nil, trace, errors.New(response.Message)
	}

	err = jsonx.Unmarshal(trace.ResponseBody, response)
	if err != nil {
		return nil, trace, err
	}

	return response, trace, nil
}

// FetchMedia fetches Twilio MCS media metadata by SID.
func (c *Client) FetchMedia(mediaSid string) (*Media, *httpx.Trace, error) {
	fetchURL := fmt.Sprintf("https://mcs.us1.twilio.com/v1/Services/%s/Media/%s", c.serviceSid, mediaSid)
	response := &Media{}
	trace, err := c.get(fetchURL, url.Values{}, response)
	if err != nil {
		return nil, trace, err
	}
	return response, trace, nil
}

// Conversation is a Twilio Conversations resource.
type Conversation struct {
	AccountSid          string     `json:"account_sid,omitempty"`
	ChatServiceSid      string     `json:"chat_service_sid,omitempty"`
	MessagingServiceSid string     `json:"messaging_service_sid,omitempty"`
	Sid                 string     `json:"sid,omitempty"`
	FriendlyName        string     `json:"friendly_name,omitempty"`
	UniqueName          string     `json:"unique_name,omitempty"`
	Attributes          string     `json:"attributes,omitempty"`
	State               string     `json:"state,omitempty"`
	DateCreated         *time.Time `json:"date_created,omitempty"`
	DateUpdated         *time.Time `json:"date_updated,omitempty"`
	URL                 string     `json:"url,omitempty"`
}

type CreateConversationParams struct {
	FriendlyName string `json:"FriendlyName,omitempty"`
	UniqueName   string `json:"UniqueName,omitempty"`
	Attributes   string `json:"Attributes,omitempty"`
}

// Participant is a conversation participant.
type Participant struct {
	AccountSid      string     `json:"account_sid,omitempty"`
	ConversationSid string     `json:"conversation_sid,omitempty"`
	Sid             string     `json:"sid,omitempty"`
	Identity        string     `json:"identity,omitempty"`
	DateCreated     *time.Time `json:"date_created,omitempty"`
	DateUpdated     *time.Time `json:"date_updated,omitempty"`
	URL             string     `json:"url,omitempty"`
}

type CreateParticipantParams struct {
	Identity string `json:"Identity,omitempty"`
}

// ConversationWebhook is a conversation-scoped webhook.
type ConversationWebhook struct {
	AccountSid      string                 `json:"account_sid,omitempty"`
	ConversationSid string                 `json:"conversation_sid,omitempty"`
	Sid             string                 `json:"sid,omitempty"`
	Target          string                 `json:"target,omitempty"`
	Configuration   map[string]interface{} `json:"configuration,omitempty"`
	DateCreated     *time.Time             `json:"date_created,omitempty"`
	DateUpdated     *time.Time             `json:"date_updated,omitempty"`
	URL             string                 `json:"url,omitempty"`
}

type CreateConversationWebhookParams struct {
	Target               string
	ConfigurationUrl     string
	ConfigurationMethod  string
	ConfigurationFilters []string
}

// InteractionChannelParams is the Channel object for Interactions create.
type InteractionChannelParams struct {
	Type        string                 `json:"type"`
	InitiatedBy string                 `json:"initiated_by"`
	Properties  map[string]interface{} `json:"properties,omitempty"`
}

// InteractionRoutingParams is the Routing object for Interactions create.
type InteractionRoutingParams struct {
	Properties InteractionRoutingProperties `json:"properties"`
}

type InteractionRoutingProperties struct {
	WorkspaceSid          string                 `json:"workspace_sid"`
	WorkflowSid           string                 `json:"workflow_sid,omitempty"`
	TaskChannelUniqueName string                 `json:"task_channel_unique_name,omitempty"`
	Attributes            map[string]interface{} `json:"attributes,omitempty"`
}

type CreateInteractionParams struct {
	Channel      InteractionChannelParams
	Routing      InteractionRoutingParams
	WebhookTtids []string
}

// FlexConfiguration is a subset of GET /v1/Configuration.
type FlexConfiguration struct {
	AccountSid      string `json:"account_sid,omitempty"`
	FlexInstanceSid string `json:"flex_instance_sid,omitempty"`
}

type CreateInteractionWebhookParams struct {
	Type          string
	WebhookUrl    string
	WebhookMethod string
	WebhookEvents []string
	FriendlyName  string
}

// InteractionWebhook is returned when registering an Interaction webhook.
type InteractionWebhook struct {
	Ttid          string   `json:"ttid,omitempty"`
	AccountSid    string   `json:"account_sid,omitempty"`
	InstanceSid   string   `json:"instance_sid,omitempty"`
	WebhookUrl    string   `json:"webhook_url,omitempty"`
	WebhookEvents []string `json:"webhook_events,omitempty"`
	Type          string   `json:"type,omitempty"`
}

// Interaction is a Flex Interaction resource.
type Interaction struct {
	Sid     string                 `json:"sid,omitempty"`
	Channel map[string]interface{} `json:"channel,omitempty"`
	Routing InteractionRouting     `json:"routing,omitempty"`
	URL     string                 `json:"url,omitempty"`
	Links   map[string]string      `json:"links,omitempty"`
}

type InteractionRouting struct {
	Properties InteractionRoutingResult `json:"properties,omitempty"`
}

type InteractionRoutingResult struct {
	Sid          string             `json:"sid,omitempty"`
	Attributes   flexJSONAttributes `json:"attributes,omitempty"`
	WorkspaceSid string             `json:"workspace_sid,omitempty"`
	WorkflowSid  string             `json:"workflow_sid,omitempty"`
}

// flexJSONAttributes accepts Twilio Interaction routing attributes as either a
// JSON object or a JSON-encoded string (both appear in API responses).
type flexJSONAttributes map[string]interface{}

func (a *flexJSONAttributes) UnmarshalJSON(data []byte) error {
	data = bytes.TrimSpace(data)
	if len(data) == 0 || string(data) == "null" {
		*a = nil
		return nil
	}
	if data[0] == '"' {
		var encoded string
		if err := json.Unmarshal(data, &encoded); err != nil {
			return err
		}
		if strings.TrimSpace(encoded) == "" {
			*a = nil
			return nil
		}
		var obj map[string]interface{}
		if err := json.Unmarshal([]byte(encoded), &obj); err != nil {
			return err
		}
		*a = obj
		return nil
	}
	var obj map[string]interface{}
	if err := json.Unmarshal(data, &obj); err != nil {
		return err
	}
	*a = obj
	return nil
}

// InteractionChannel is returned when closing an interaction channel.
type InteractionChannel struct {
	Sid            string `json:"sid,omitempty"`
	InteractionSid string `json:"interaction_sid,omitempty"`
	Type           string `json:"type,omitempty"`
	Status         string `json:"status,omitempty"`
	URL            string `json:"url,omitempty"`
}

// ConversationMessage is a Conversations message resource.
type ConversationMessage struct {
	AccountSid      string                   `json:"account_sid,omitempty"`
	ConversationSid string                   `json:"conversation_sid,omitempty"`
	Sid             string                   `json:"sid,omitempty"`
	Index           int                      `json:"index,omitempty"`
	Author          string                   `json:"author,omitempty"`
	Body            string                   `json:"body,omitempty"`
	Media           []map[string]interface{} `json:"media,omitempty"`
	Attributes      string                   `json:"attributes,omitempty"`
	DateCreated     *time.Time               `json:"date_created,omitempty"`
	DateUpdated     *time.Time               `json:"date_updated,omitempty"`
	URL             string                   `json:"url,omitempty"`
}

type CreateConversationMessageParams struct {
	Author      string `json:"Author,omitempty"`
	Body        string `json:"Body,omitempty"`
	MediaSid    string `json:"MediaSid,omitempty"`
	DateCreated string `json:"DateCreated,omitempty"`
}

type CreateMediaParams struct {
	FileName string `json:"FileName,omitempty"`
	Media    []byte `json:"Media,omitempty"`
	Author   string `json:"Author,omitempty"`
}

type Media struct {
	Sid               string `json:"sid"`
	ServiceSid        string `json:"service_sid"`
	DateCreated       string `json:"date_created"`
	DateUploadUpdated string `json:"date_upload_updated"`
	DateUpdated       string `json:"date_updated"`
	Links             struct {
		Content                string `json:"content"`
		ContentDirectTemporary string `json:"content_direct_temporary"`
	} `json:"links"`
	Size                int         `json:"size"`
	ContentType         string      `json:"content_type"`
	Filename            string      `json:"filename"`
	Author              string      `json:"author"`
	Category            string      `json:"category"`
	MessageSid          interface{} `json:"message_sid"`
	ChannelSid          interface{} `json:"channel_sid"`
	URL                 string      `json:"url"`
	IsMultipartUpstream bool        `json:"is_multipart_upstream"`
}

// ParseExternalID splits conversation:interaction:channel composite external IDs.
// Legacy tickets that only stored a conversation/channel SID still parse as conversation-only.
func ParseExternalID(externalID string) (conversationSid, interactionSid, channelSid string) {
	parts := strings.Split(externalID, ":")
	switch len(parts) {
	case 3:
		return parts[0], parts[1], parts[2]
	default:
		return externalID, "", ""
	}
}

// FormatExternalID builds the composite ticket external ID.
func FormatExternalID(conversationSid, interactionSid, channelSid string) string {
	return fmt.Sprintf("%s:%s:%s", conversationSid, interactionSid, channelSid)
}

// InteractionChannelSidFromResponse extracts the interaction channel SID (UO…) from an Interaction create response.
func InteractionChannelSidFromResponse(interaction *Interaction) string {
	if interaction == nil {
		return ""
	}
	if sid, ok := interaction.Channel["sid"].(string); ok && sid != "" {
		return sid
	}
	if sid, ok := interaction.Routing.Properties.Attributes["flexInteractionChannelSid"].(string); ok && sid != "" {
		return sid
	}
	return ""
}

func removeEmpties(uv url.Values) url.Values {
	for k, v := range uv {
		if len(v) == 0 || len(v[0]) == 0 {
			delete(uv, k)
		}
	}
	return uv
}
