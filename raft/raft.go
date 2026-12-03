package raft

type Role string

const (
	Follower Role = "follower"
	Candidate Role = "candidate"
	Leader Role = "leader"
)

type Node struct {
	id   string
	role Role
}

func NewNode(id string) *Node {
	return &Node{id: id, role: Follower}
}

func (n *Node) ID() string { return n.id }
func (n *Node) Role() Role { return n.role }

func (n *Node) BecomeCandidate() { n.role = Candidate }
func (n *Node) BecomeLeader() { n.role = Leader }
func (n *Node) ResetToFollower() { n.role = Follower }

type Cluster struct {
	nodes []*Node
}

func NewCluster(ids ...string) *Cluster {
	cluster := &Cluster{nodes: make([]*Node, 0, len(ids))}
	for _, id := range ids {
		cluster.nodes = append(cluster.nodes, NewNode(id))
	}
	return cluster
}

func (c *Cluster) Nodes() []*Node { return c.nodes }

func (c *Cluster) ElectLeader() *Node {
	for _, node := range c.nodes {
		node.ResetToFollower()
	}
	winner := c.nodes[0]
	winner.BecomeLeader()
	return winner
}
