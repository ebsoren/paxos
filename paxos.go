package paxos

import (
	"fmt"
	"sync"
)

type ClientRequest struct {
	ok       chan bool
	proposal Proposal
}

type Response struct {
	proposal Proposal
	OK       bool
}

type Request struct {
	proposal Proposal
	response chan Response
}

type Proposal struct {
	Num   uint64
	Value interface{}
}

type PaxosNode struct {
	proposeChan chan Request
	acceptChan  chan Request
	addPeerChan chan *PaxosNode
	requestChan chan ClientRequest
}

func (p *PaxosNode) Init() {
	p.proposeChan = make(chan Request)
	p.acceptChan = make(chan Request)
	p.requestChan = make(chan ClientRequest)
	p.addPeerChan = make(chan *PaxosNode)

	go func(prepareChan chan Request, acceptChan chan Request) {
		var value interface{} = nil
		var maxNum uint64 = 0
		var maxAccepted uint64 = 0

		for {
			select {
			case prepareRequest := <-prepareChan:
				if prepareRequest.proposal.Num > maxNum {
					maxNum = prepareRequest.proposal.Num
					prepareRequest.response <- Response{proposal: Proposal{Value: value, Num: maxAccepted}, OK: true}
				} else {
					prepareRequest.response <- Response{OK: false}
				}
			case acceptRequest := <-acceptChan:
				if acceptRequest.proposal.Num >= maxNum {
					value = acceptRequest.proposal.Value
					maxAccepted = acceptRequest.proposal.Num
					acceptRequest.response <- Response{proposal: Proposal{Value: value, Num: maxAccepted}, OK: true}
				} else {
					acceptRequest.response <- Response{OK: false}
				}
			}
		}
	}(p.proposeChan, p.acceptChan)

	go func(addPeerChan chan *PaxosNode, requestChan chan ClientRequest) {
		var peers []*PaxosNode
		var seqNum uint64 = 0

		for {
			select {
			case peer := <-addPeerChan:
				peers = append(peers, peer)

			case request := <-requestChan:
				seqNum++
				chosen := false

				for !chosen {
					prepareResponses := make([]Response, len(peers))
					var wg sync.WaitGroup

					for i, peer := range peers {
						wg.Add(1)
						go func(idx int, p *PaxosNode) {
							defer wg.Done()
							resp := Response{}
							err := p.Propose(Proposal{Num: seqNum, Value: request.proposal.Value}, &resp)
							if err == nil {
								prepareResponses[idx] = resp
							}
						}(i, peer)
					}
					wg.Wait()

					okCount := 0
					var highestNum uint64 = 0
					var valueToPropose interface{} = request.proposal.Value

					for _, resp := range prepareResponses {
						if resp.OK {
							okCount++
							if resp.proposal.Value != nil && resp.proposal.Num > highestNum {
								highestNum = resp.proposal.Num
								valueToPropose = resp.proposal.Value
							}
						}
					}

					if okCount <= len(peers)/2 {
						seqNum++
						continue
					}

					acceptResponses := make([]Response, len(peers))
					var wg2 sync.WaitGroup

					for i, peer := range peers {
						wg2.Add(1)
						go func(idx int, p *PaxosNode) {
							defer wg2.Done()
							resp := Response{}
							err := p.Accept(Proposal{Num: seqNum, Value: valueToPropose}, &resp)
							if err == nil {
								acceptResponses[idx] = resp
							}
						}(i, peer)
					}
					wg2.Wait()

					okCount = 0
					for _, resp := range acceptResponses {
						if resp.OK {
							okCount++
						}
					}

					if okCount > len(peers)/2 {
						chosen = true
					} else {
						seqNum++
					}
				}

				request.ok <- chosen
			}
		}
	}(p.addPeerChan, p.requestChan)
}

func (p *PaxosNode) Propose(proposal Proposal, response *Response) error {
	request := Request{proposal: proposal, response: make(chan Response)}
	p.proposeChan <- request
	res, ok := <-request.response
	if ok {
		*response = res
		return nil
	}
	return fmt.Errorf("failed")
}

func (p *PaxosNode) Accept(proposal Proposal, response *Response) error {
	request := Request{proposal: proposal, response: make(chan Response)}
	p.acceptChan <- request
	res, ok := <-request.response
	if ok {
		*response = res
		return nil
	}
	return fmt.Errorf("failed")
}

func (p *PaxosNode) HandleRequest(proposal Proposal, response *bool) error {
	c := make(chan bool)
	p.requestChan <- ClientRequest{ok: c, proposal: proposal}
	*response = <-c
	return nil
}