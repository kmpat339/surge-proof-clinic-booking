package main

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
)

// lets patient join the sqs and checks who was admitted (redis)
type waitingRoom struct {
	queue	*sqs.Client
	queueURL	string
	rdb	*redis.Client
}

// what goes into the queue for each patient that joins
type ticketMsg struct {
	Ticket	string	`json:"ticket"`
	JoinedMs	int64	`json:"joined_ms"`
}

// builds waiting room when WAITING_ROOM_ENABLED = true
func newWaitingRoom(ctx context.Context) (*waitingRoom, error) {
	// waiting room off. return nil 
	if os.Getenv("WAITING_ROOM_ENABLED") != "true" {
		return nil, nil
	}

	// aws credentials from task role
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, err
	}

	return &waitingRoom{
		queue: sqs.NewFromConfig(cfg),
		queueURL: os.Getenv("WAITING_ROOM_QUEUE_URL"),
		rdb: redis.NewClient(&redis.Options{Addr: os.Getenv("REDIS_ADDR")}),
	}, nil

}

// the redis key for an admitted ticket. admitter creates this key when it lets the ticket in
func admittedKey(ticket string) string {
	return "wr:admitted:" + ticket
}

// handles the POST /join. puts a new ticket in the queue and returns it
func (w *waitingRoom) join(c *gin.Context) {
	// random ticket id
	ticket := "t-" + newRequestID()
	// message for the admitter on which ticket and when it joined
	body, _ := json.Marshal(ticketMsg{Ticket: ticket, JoinedMs: time.Now().UnixMilli()})

	// put the ticket in line
	_, err := w.queue.SendMessage(c.Request.Context(), &sqs.SendMessageInput{
		QueueUrl: aws.String(w.queueURL),
		MessageBody: aws.String(string(body)), 
	})
	if err != nil {
		c.Error(err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "internal"})
		return
	}
	c.JSON(http.StatusCreated, gin.H{"ticket": ticket})
}

// handles the GET /status?ticket=. has the ticket been admitted
func (w *waitingRoom) status(c *gin.Context) {
	ticket := c.Query("ticket")
	// returns 1 if the admitter created this ticket's key and 0 if not
	n, err := w.rdb.Exists(c.Request.Context(), admittedKey(ticket)).Result()
	if err != nil {
		c.Error(err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "internal"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"admitted": n==1})

}


// on the hold routes, only admitted tickets can book
func (w *waitingRoom) requireAdmitted(c *gin.Context) {
	// patient sends ticket in this header
	ticket := c.GetHeader("X-ticket")
	n, err := w.rdb.Exists(c.Request.Context(), admittedKey(ticket)).Result()
	if err != nil || n == 0 {
		// not admitted or redis failed
		// reject so nobody can skip line
		c.Set("outcome", "not_admitted")
		c.AbortWithStatusJSON(http.StatusForbidden, gin.H{"error": "not_admitted"})
		return
	}
	// admitted so continue to hold
	c.Next()
}

